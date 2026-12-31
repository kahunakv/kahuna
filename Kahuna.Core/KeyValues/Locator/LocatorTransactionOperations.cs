
using Kommander;
using Kommander.Time;
using Kommander.Diagnostics;

using System.Collections.Concurrent;
using System.Diagnostics;
using System.Runtime.CompilerServices;

using Kahuna.Server.Communication.Internode;
using Kahuna.Server.Configuration;
using Kahuna.Server.KeyValues.Logging;
using Kahuna.Server.KeyValues.Ranges;
using Kahuna.Server.KeyValues.Transactions;
using Kahuna.Server.KeyValues.Transactions.Data;
using Kahuna.Shared.KeyValue;

using Kahuna.Server.Routing;
using Kahuna.Server.Time;
using Kahuna.Shared.Routing;

namespace Kahuna.Server.KeyValues;

/// <summary>
/// Interactive transaction sessions and operation registration: start, commit, rollback, begin / complete operation, working set and close.
/// </summary>
internal sealed class LocatorTransactionOperations
{
    private readonly KeyValuesManager manager;

    private readonly IRaft raft;

    private readonly IInterNodeCommunication interNodeCommunication;

    private readonly DataPartitionRouter dataPartitionRouter;

    private readonly ILogger<IKahuna> logger;

    private readonly LocatorRouting routing;

    // Instance-owned session-registration counts, beside the process-wide meter counters: in-process test
    // clusters share the static meter across every node, so a per-node figure (how many registration calls ONE
    // node made for ONE transaction) is only readable here.
    private readonly SessionRegistrationTelemetry sessionRegistration = new();

    private readonly NodeClock clock;

    /// <summary>
    /// How long a peer has to answer a question that it answers from its memory, such as whether it holds a session.
    /// A machine that is gone gives no answer and no error, and the transport gives up on it only after
    /// <see cref="GrpcServerBatcher.RequestDeadline"/>. A peer that is silent for this long counts as one that did
    /// not answer, never as one that said no.
    /// </summary>
    internal const int PeerAnswerLimitMs = PartitionApplyFingerprintProbe.PeerTimeoutMs;

    // The check that a commit or a rollback served here passes to the coordinator when a peer held the session and
    // did not finish the call: the session can have ended since. One delegate for the life of the node.
    private readonly LostSessionPeerCheck noReachablePeerHoldsSession;

    // The check when it is known already that no peer that answers holds the session: this node just asked each of
    // them, or it is in no cluster. A session is never created again, so asking again cannot find one.
    private static readonly LostSessionPeerCheck NoPeerHoldsSession = static (_, _) => Task.FromResult(true);

    internal LocatorTransactionOperations(LocatorRouting routing)
    {
        this.manager = routing.Manager;
        this.raft = routing.Raft;
        this.interNodeCommunication = routing.InterNodeCommunication;
        this.dataPartitionRouter = routing.DataPartitionRouter;
        this.logger = routing.Logger;
        this.routing = routing;
        this.clock = routing.Configuration.Clock;
        this.noReachablePeerHoldsSession = NoReachablePeerHoldsSessionAsync;
    }

    /// <summary>
    /// Attempts to locate the appropriate partition leader and starts a transaction based on the provided options.
    /// </summary>
    /// <param name="options">The transaction options, including a unique identifier used to determine the partition.</param>
    /// <param name="cancellationToken">A token to monitor for cancellation requests.</param>
    /// <returns>A tuple containing the result of the transaction operation (<see cref="KeyValueResponseType"/>),
    /// and a <see cref="TransactionHandle"/> that must be used for all subsequent commit/rollback calls.</returns>
    public async Task<(KeyValueResponseType, TransactionHandle)> LocateAndStartTransaction(KeyValueTransactionOptions options, CancellationToken cancellationToken)
    {
        if (string.IsNullOrEmpty(options.CoordinatorKey))
            options.CoordinatorKey = Guid.NewGuid().ToString("N");

        // The node the start entered is the caller's node. A forwarded start arrives with it already set.
        if (string.IsNullOrEmpty(options.ClientNode))
            options.ClientNode = raft.GetLocalEndpoint();

        if (!TryPinCoordinator(options, out int partitionId))
            return new(KeyValueResponseType.InvalidInput, TransactionHandle.None);

        // A session begun on a stopping node would be coordinated by a node that is going away.
        if (routing.RefusesWhileStopping())
            return new(KeyValueResponseType.MustRetry, TransactionHandle.None);

        if (!raft.Joined || await routing.AmILeaderIfHosted(partitionId, cancellationToken))
            return await manager.StartTransaction(options);

        string? leader = await routing.TryWaitForLeader(partitionId, cancellationToken);
        if (leader is null || leader == raft.GetLocalEndpoint())
            return new(KeyValueResponseType.MustRetry, TransactionHandle.None);

        logger.LogStartTransactionRedirected(options.CoordinatorKey, partitionId, leader);

        using LeaderForwardScope.Scope waiting = LeaderForwardScope.Enter(raft, leader, partitionId);
        return await interNodeCommunication.StartTransaction(leader, options, cancellationToken);
    }

    /// <summary>
    /// The partition whose leader hosts the session for <paramref name="coordinatorKey"/>: the partition a
    /// pinned key names, otherwise the hash rule on the key. A pinned partition is read from the key and
    /// never from the range map, so a split or move of the caller's range between start and commit cannot
    /// send a later call to a partition other than the session's.
    /// </summary>
    private int LocateCoordinator(string coordinatorKey) =>
        CoordinatorKeys.TryGetPinnedPartition(coordinatorKey, out int pinned) ? pinned : dataPartitionRouter.Locate(coordinatorKey);

    /// <summary>
    /// Resolves the partition a new session starts on and, when the caller chose one, rewrites
    /// <see cref="KeyValueTransactionOptions.CoordinatorKey"/> into the pinned form that carries it. A key that
    /// is already pinned (a start forwarded from another node, or a caller that composed the form) keeps its
    /// partition. False, with nothing started, for a malformed pinned key, for a pinned key that disagrees
    /// with <see cref="KeyValueTransactionOptions.CoordinatorPartitionId"/>, and for an id that names no data
    /// partition: a refused id must never fall back to the hash rule, because the caller asked for placement
    /// it would then silently not get.
    /// </summary>
    private bool TryPinCoordinator(KeyValueTransactionOptions options, out int partitionId)
    {
        string key = options.CoordinatorKey;
        int? requested = options.CoordinatorPartitionId;

        if (CoordinatorKeys.IsReserved(key))
        {
            if (!CoordinatorKeys.TryGetPinnedPartition(key, out partitionId))
            {
                logger.LogStartTransactionCoordinatorPartitionRefused(key, requested, "the key uses the reserved pinned form but does not parse");
                return false;
            }

            if (requested is { } explicitPartition && explicitPartition != partitionId)
            {
                logger.LogStartTransactionCoordinatorPartitionRefused(key, requested, "the pinned key names another partition");
                return false;
            }
        }
        else if (requested is { } chosen)
        {
            partitionId = chosen;
        }
        else
        {
            partitionId = dataPartitionRouter.Locate(key);
            return true;
        }

        if (!IsDataPartition(partitionId))
        {
            logger.LogStartTransactionCoordinatorPartitionRefused(key, requested, "no data partition has this id");
            return false;
        }

        if (!CoordinatorKeys.IsReserved(key))
            options.CoordinatorKey = CoordinatorKeys.Pin(partitionId, key);

        return true;
    }

    /// <summary>
    /// True when <paramref name="partitionId"/> names a user partition the committed partition map holds. A
    /// partition's generation starts at 1 and reads 0 once it is removed or was never created, so the
    /// generation answers without copying the map. Before this node joins a cluster no map is applied yet and
    /// only the system partition is refused; the start then runs locally whatever the id names.
    /// </summary>
    private bool IsDataPartition(int partitionId)
    {
        if (partitionId < DataPartitionRouter.FirstUserPartitionId)
            return false;

        return !raft.Joined || raft.GetPartitionGeneration(partitionId) > 0;
    }

    /// <summary>
    /// Locates the appropriate partition and commits the transaction identified by <paramref name="handle"/>.
    /// </summary>
    /// <param name="handle">The handle returned by <see cref="LocateAndStartTransaction"/>.</param>
    /// <param name="acquiredLocks">The list of keys that have been locked as part of the transaction.</param>
    /// <param name="modifiedKeys">The list of keys that have been modified as part of the transaction.</param>
    /// <param name="readKeys">The list of keys read during the transaction.</param>
    /// <param name="cancellationToken">A token to cancel the asynchronous operation.</param>
    /// <returns>
    /// A <see cref="KeyValueResponseType"/> indicating the outcome of the transaction operation.
    /// </returns>
    /// <summary>
    /// True when this node holds the interactive session for <paramref name="transactionId"/>. Sessions live on
    /// the node that began them and do not move with the coordinator partition's leadership: the session's own
    /// finalizer forwards its durable operations to whichever node leads the partition now. Routing a commit,
    /// rollback or operation for a session this node owns to the current leader — which has no such session —
    /// answered every commit in flight on a stepped-down leader with "No transaction session" until the client's
    /// deadline (~100 indeterminate commits per leader pause under a paused disk).
    /// </summary>
    private bool OwnsSession(HLCTimestamp transactionId) => manager?.Coordinator?.HasSession(transactionId) == true;

    /// <summary>
    /// True when this node answers a commit or a rollback of <paramref name="transactionId"/> itself, whoever leads
    /// the coordinator partition: it holds the session, or the session ended here and the node still keeps how. A
    /// caller that lost the answer sends the call again, and the leadership can have moved since. A transaction
    /// without a record (only ephemeral writes, or no writes) has its outcome on this node only, so sending the call
    /// on would answer that the transaction is unknown.
    ///
    /// <para>The outcome is kept before the session is removed, so a session that ends between the two reads is found
    /// by the second one.</para>
    /// </summary>
    private bool AnswersFinalize(HLCTimestamp transactionId) =>
        manager?.Coordinator is { } coordinator && (coordinator.HasSession(transactionId) || coordinator.HasKnownRetainedOutcome(transactionId));

    /// <summary>
    /// Whether this leader may look for a session it does not hold on its peers: for every request that is not
    /// itself such a probe. A node that does not lead the partition forwards the request and never probes, and a
    /// probed peer answers for itself only (<see cref="ForwardedRequestScope.IsTerminal"/>). A request therefore
    /// costs at most <see cref="ForwardedRequestScope.MaxForwardHops"/> forwards and one probe of each peer,
    /// whichever node the caller reached. The leader probes for a request that arrives after a second forward
    /// too: a caller that does not know the leader can send it to another replica, which sends it on. Answered
    /// from the leader's own table, such a commit, rollback or lock registration missed the session, and the
    /// session's locks stayed on the data leaders until their lease ran out.
    /// </summary>
    private static bool MayProbePeersForOwner => !ForwardedRequestScope.IsTerminal;

    /// <summary>
    /// Asks one peer something that it answers from its memory, and waits at most <see cref="PeerAnswerLimitMs"/>.
    /// A peer that is silent for longer gives <paramref name="unanswered"/>, which is what the transport gives for a
    /// peer that it cannot reach. The call can still arrive, as any call whose answer was lost.
    /// </summary>
    private async Task<T> AskPeerAsync<T>(Func<CancellationToken, Task<T>> ask, T unanswered, CancellationToken cancellationToken)
    {
        using CancellationTokenSource limit = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken);
        clock.CancelAfter(limit, PeerAnswerLimitMs);

        try
        {
            // A batched call does not end with its token, so the wait for it does.
            return await ask(limit.Token).WaitAsync(limit.Token).ConfigureAwait(false);
        }
        catch (Exception) when (limit.IsCancellationRequested && !cancellationToken.IsCancellationRequested)
        {
            return unanswered;
        }
    }

    /// <summary>
    /// What the peers of this node answered to the question whether they hold a session.
    /// </summary>
    /// <param name="Holder">The peer that holds the session, or null when no peer that answered holds it.</param>
    /// <param name="Reached">Without a holder: the peers that were not silent. One of them can also have failed at
    /// once, or run a version that gives no clear answer.</param>
    /// <param name="Unanswered">Without a holder: the peers that gave no clear answer, so one of them can hold the
    /// session. Null when every peer answered that it holds no session: the session is then gone for good.</param>
    private readonly record struct SessionSearch(string? Holder, List<string> Reached, List<UnansweredPeer>? Unanswered)
    {
        /// <summary>Whether a peer gave no answer in time.</summary>
        public bool AnySilent => Unanswered is not null && Unanswered.Exists(static peer => peer.Silent);
    }

    /// <summary>
    /// Asks every peer at the same time whether it holds the session of <paramref name="transactionId"/>, and returns
    /// as soon as one says that it does. Without a holder this takes at most <see cref="PeerAnswerLimitMs"/>,
    /// whatever the number of peers that are gone.
    ///
    /// <para>The question is the release of an operation that no session has registered, which each peer answers for
    /// itself (<see cref="ForwardedRequestScope.EnterTerminal"/>): the owner acknowledges it and changes nothing, and
    /// a peer without the session answers <see cref="OperationRegistrar.SessionAbsent"/>. A peer built before the
    /// no-session answer gives neither. The witnesses of a standalone node run no coordinator and never answer, so
    /// they hold no session and are not asked.</para>
    /// </summary>
    private async Task<SessionSearch> FindSessionAsync(string coordinatorKey, HLCTimestamp transactionId, CancellationToken cancellationToken)
    {
        using ForwardedRequestScope.Scope terminal = ForwardedRequestScope.EnterTerminal();

        string local = raft.GetLocalEndpoint();
        TransactionOperationId questionId = TransactionOperationId.NewRandom();
        OperationCompletionPayload question = new() { CachedType = KeyValueResponseType.MustRetry };

        List<Task<(string Peer, KeyValueResponseType? Answer)>> asked = [];

        foreach (RaftNode peer in raft.GetNodes())
        {
            if (peer.Endpoint != local && !EmbeddedRaftCommunication.IsWitness(peer.Endpoint))
                asked.Add(AskForSessionAsync(peer.Endpoint));
        }

        List<string> reached = new(asked.Count);
        List<UnansweredPeer>? unanswered = null;

        await foreach (Task<(string Peer, KeyValueResponseType? Answer)> ended in Task.WhenEach(asked).ConfigureAwait(false))
        {
            (string peer, KeyValueResponseType? answer) = await ended.ConfigureAwait(false);

            // The questions still open end by themselves, at the latest at the limit.
            if (answer == KeyValueResponseType.Set)
                return new SessionSearch(peer, [], Unanswered: null);

            if (answer != OperationRegistrar.SessionAbsent)
                (unanswered ??= []).Add(new UnansweredPeer(peer, Silent: answer is null));

            if (answer is not null)
                reached.Add(peer);
        }

        return new SessionSearch(null, reached, unanswered);

        // The type of the peer's answer, or null when it gave none in time.
        async Task<(string Peer, KeyValueResponseType? Answer)> AskForSessionAsync(string peer)
        {
            try
            {
                return (peer, await AskPeerAsync<KeyValueResponseType?>(
                    async token => (await interNodeCommunication.CompleteOperation(peer, coordinatorKey, transactionId, questionId, question, token).ConfigureAwait(false)).outcome,
                    unanswered: null, cancellationToken).ConfigureAwait(false));
            }
            catch (Exception ex) when (ex is not OperationCanceledException)
            {
                if (logger.IsEnabled(LogLevel.Debug))
                    logger.LogSessionProbeFailed(peer, transactionId, ex.GetType().Name, ex.Message);

                return (peer, KeyValueResponseType.MustRetry);
            }
        }
    }

    /// <summary>What came of offering a commit, a rollback or a close to the peers.</summary>
    /// <param name="Served">The definitive answer of a peer, or null when no peer gave one.</param>
    /// <param name="PeerHeldSession">Whether a peer said that it holds the session.</param>
    /// <param name="Undecided">Whether a peer that did not serve the call can hold the session: it was silent, it
    /// failed, or it answered <c>MustRetry</c>.</param>
    private readonly record struct SessionOffer<T>(T? Served, bool PeerHeldSession, bool Undecided) where T : struct;

    /// <summary>
    /// Offers a commit, a rollback or a close for a session this leader does not hold to the peer that holds it: the
    /// session was begun on the previous leader and stayed there. The membership roster cannot name that peer, because
    /// peers' node ids are not carried on it, so the peers are asked first (<see cref="FindSessionAsync"/>). This runs
    /// only on the rare leader-but-not-owner path, never on a steady-state commit.
    ///
    /// <para>The holder does the work of the call, so it gets the time that the transport allows. When no peer holds
    /// the session, the call goes to each peer that was not silent, in turn: the peer where the session ended answers
    /// a commit or a rollback from the outcome it kept, and a peer that also takes itself for the leader can answer
    /// from the record. That is no work for a session, so it is limited like the question. A silent peer is not
    /// offered the call. The caller falls back to its local answer when no peer served it.</para>
    /// </summary>
    private async Task<SessionOffer<T>> OfferToSessionHolderAsync<T>(
        string coordinatorKey, HLCTimestamp transactionId, Func<string, CancellationToken, Task<T>> offer, T unanswered,
        Func<T, KeyValueResponseType> status, CancellationToken cancellationToken) where T : struct
    {
        SessionSearch search = await FindSessionAsync(coordinatorKey, transactionId, cancellationToken);

        using ForwardedRequestScope.Scope terminal = ForwardedRequestScope.EnterTerminal();

        if (search.Holder is { } holder)
        {
            (T? served, bool undecided) = await ReadPeerAsync(holder, peer => offer(peer, cancellationToken), status);
            return new SessionOffer<T>(served, PeerHeldSession: true, undecided);
        }

        bool anyUndecided = search.AnySilent;

        foreach (string reached in search.Reached)
        {
            (T? served, bool undecided) = await ReadPeerAsync(
                reached, peer => AskPeerAsync(token => offer(peer, token), unanswered, cancellationToken), status);

            if (served is not null)
                return new SessionOffer<T>(served, PeerHeldSession: false, Undecided: false);

            anyUndecided |= undecided;
        }

        return new SessionOffer<T>(null, PeerHeldSession: false, anyUndecided);
    }

    /// <summary>
    /// Sends one call to <paramref name="peer"/> and returns its answer when it is definitive. <c>Errored</c> is the
    /// answer of a peer that does not hold the session. <c>MustRetry</c> and a failure leave open whether it does.
    /// </summary>
    private async Task<(T? Served, bool Undecided)> ReadPeerAsync<T>(string peer, Func<string, Task<T>> ask, Func<T, KeyValueResponseType> status) where T : struct
    {
        try
        {
            T answer = await ask(peer);

            return status(answer) switch
            {
                KeyValueResponseType.Errored => (null, false),
                KeyValueResponseType.MustRetry => (null, true),
                _ => (answer, false)
            };
        }
        catch (KahunaServerException)
        {
            // A refusal, not a failure of the peer.
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            logger.LogWarning(ex, "Probing {Peer} for the owner of a transaction session failed; trying the next peer", peer);
        }

        return (null, true);
    }

    /// <summary>
    /// Offers the registration or the working-set query of a session this leader does not hold to each peer in turn,
    /// and returns the first definitive answer, or null when no peer served it. The owner answers both from its
    /// memory, so <paramref name="ask"/> limits the wait for each peer (<see cref="AskPeerAsync"/>).
    /// </summary>
    private async Task<T?> ProbePeersForSessionAsync<T>(Func<string, Task<T>> ask, Func<T, KeyValueResponseType> status) where T : struct
    {
        // Each peer answers for itself: one that does not hold the session must not send the probe back to this
        // leader, and one that also believes it leads must not start a round of its own.
        using ForwardedRequestScope.Scope terminal = ForwardedRequestScope.EnterTerminal();

        string local = raft.GetLocalEndpoint();

        foreach (RaftNode peer in raft.GetNodes())
        {
            if (peer.Endpoint == local)
                continue;

            (T? served, _) = await ReadPeerAsync(peer.Endpoint, ask, status);
            if (served is not null)
                return served;
        }

        return null;
    }

    /// <summary>
    /// Asks the peers for the session of <paramref name="handle"/>, and returns false when one of them holds it. A
    /// peer that does not answer counts as one that does not hold it, which is the case of a dead node, of a live node
    /// that is cut off from this one, and of a live node that is silent for <see cref="PeerAnswerLimitMs"/>. The
    /// caller then aborts through the record at the anchor, so a commit of that node that is first in the log wins.
    ///
    /// <para>The offer of a commit or a rollback cannot give this answer: a peer that holds the session and cannot
    /// finish the call now answers <c>MustRetry</c>, as a peer without the session does.</para>
    /// </summary>
    private async Task<bool> NoReachablePeerHoldsSessionAsync(TransactionHandle handle, CancellationToken cancellationToken) =>
        (await FindSessionAsync(handle.CoordinatorKey, handle.TransactionId, cancellationToken)).Holder is null;

    public async Task<TransactionCommitAnswer> LocateAndCommitTransaction(TransactionHandle handle, CancellationToken cancellationToken)
    {
        if (handle.IsEmpty)
            return new TransactionCommitAnswer(KeyValueResponseType.Errored, null, CommitRefusalClass.UnknownTransaction, "The transaction handle is empty");

        CommitCallTimeline? timeline = BeginCommitCall();

        // The session's owner serves it, also after the session ended, whoever leads the coordinator partition now.
        if (AnswersFinalize(handle.TransactionId))
            return await manager.CommitTransaction(handle, timeline);

        // A commit of a session this node does not own is not taken on while the node stops: the sender
        // resolves the owner, or the record, through a node whose leadership view is live.
        if (routing.RefusesWhileStopping())
            return Answered(timeline, CommitCallPath.None, new TransactionCommitAnswer(KeyValueResponseType.MustRetry, null, CommitRefusalClass.Unresolved, "The node is shutting down"));

        int partitionId = LocateCoordinator(handle.CoordinatorKey);

        if (!raft.Joined || await routing.AmILeaderIfHosted(partitionId, cancellationToken))
        {
            // This node leads the coordinator partition but did not begin the session: leadership moved after
            // the session began. Offer the commit to the peer that owns it, or that kept how it ended; if none does,
            // the local answer (the canonical record, or unknown) stands.
            //
            // The node that looked for the session, or a node in no cluster, is the one that may conclude that the
            // session is lost. A commit that arrives as such an offer is answered from this node's own state.
            LostSessionPeerCheck? lostSession = raft.Joined ? null : NoPeerHoldsSession;

            if (raft.Joined && MayProbePeersForOwner)
            {
                SessionOffer<TransactionCommitAnswer> offer = await OfferToSessionHolderAsync(
                    handle.CoordinatorKey, handle.TransactionId,
                    (peer, token) => interNodeCommunication.CommitTransaction(peer, handle, token),
                    UnansweredResults.CommitTransaction(handle), static r => r.Type, cancellationToken);

                if (offer.Served is { } answer)
                    return Answered(timeline, CommitCallPath.Forwarded, answer);

                lostSession = offer.PeerHeldSession ? noReachablePeerHoldsSession : NoPeerHoldsSession;
            }

            return await manager.CommitTransaction(handle, timeline, lostSession);
        }

        string? leader = await routing.TryWaitForLeader(partitionId, cancellationToken);
        if (leader is null || leader == raft.GetLocalEndpoint())
            return Answered(timeline, CommitCallPath.None, new TransactionCommitAnswer(KeyValueResponseType.MustRetry, null, CommitRefusalClass.Unresolved, "No leader is known for the coordinator partition"));

        logger.LogCommitTransactionRedirected(handle.CoordinatorKey, partitionId, leader);

        using LeaderForwardScope.Scope waiting = LeaderForwardScope.Enter(raft, leader, partitionId);
        return Answered(timeline, CommitCallPath.Forwarded, await interNodeCommunication.CommitTransaction(leader, handle, cancellationToken));
    }

    /// <summary>Opens the stage clock of a commit call that enters this node, or returns null when it is not timed.</summary>
    private CommitCallTimeline? BeginCommitCall() => manager?.Coordinator?.CommitCalls.Begin();

    /// <summary>Ends the stage clock of a commit call that this node's coordinator did not serve, and returns its
    /// answer. The whole call is in its route stage.</summary>
    private static TransactionCommitAnswer Answered(CommitCallTimeline? timeline, CommitCallPath path, TransactionCommitAnswer answer)
    {
        if (timeline is not null)
        {
            timeline.Path = path;
            timeline.Complete(answer.Type);
        }

        return answer;
    }

    /// <summary>
    /// Locates and rolls back the transaction identified by <paramref name="handle"/>.
    /// </summary>
    /// <param name="handle">The handle returned by <see cref="LocateAndStartTransaction"/>.</param>
    /// <param name="cancellationToken">The token to monitor for cancellation requests.</param>
    /// <returns>A <see cref="KeyValueResponseType"/> indicating the result of the operation.</returns>
    public async Task<KeyValueResponseType> LocateAndRollbackTransaction(TransactionHandle handle, CancellationToken cancellationToken)
    {
        if (handle.IsEmpty)
            return KeyValueResponseType.Errored;

        if (AnswersFinalize(handle.TransactionId))
            return await manager.RollbackTransaction(handle);

        int partitionId = LocateCoordinator(handle.CoordinatorKey);

        if (!raft.Joined || await routing.AmILeaderIfHosted(partitionId, cancellationToken))
        {
            // As in LocateAndCommitTransaction: the node that looked for the session may conclude that it is lost.
            LostSessionPeerCheck? lostSession = raft.Joined ? null : NoPeerHoldsSession;

            if (raft.Joined && MayProbePeersForOwner)
            {
                SessionOffer<KeyValueResponseType> offer = await OfferToSessionHolderAsync(
                    handle.CoordinatorKey, handle.TransactionId,
                    (peer, token) => interNodeCommunication.RollbackTransaction(peer, handle, token),
                    UnansweredResults.RollbackTransaction, static r => r, cancellationToken);

                if (offer.Served is { } answer)
                    return answer;

                lostSession = offer.PeerHeldSession ? noReachablePeerHoldsSession : NoPeerHoldsSession;
            }

            return await manager.RollbackTransaction(handle, lostSession);
        }

        string? leader = await routing.TryWaitForLeader(partitionId, cancellationToken);
        if (leader is null || leader == raft.GetLocalEndpoint())
            return KeyValueResponseType.MustRetry;

        logger.LogRollbackTransactionRedirected(handle.CoordinatorKey, partitionId, leader);

        using LeaderForwardScope.Scope waiting = LeaderForwardScope.Enter(raft, leader, partitionId);
        return await interNodeCommunication.RollbackTransaction(leader, handle, cancellationToken);
    }

    /// <summary>
    /// Renews the client lease of each session in <paramref name="handles"/> (see
    /// <see cref="KeyValueTransactionOptions.ClientLeaseMs"/>) and returns one answer per handle, in order:
    /// <see cref="KeyValueResponseType.Extended"/> when the node that holds the session took the renewal,
    /// <see cref="KeyValueResponseType.DoesNotExist"/> when no node that answered holds an open session for it,
    /// <see cref="KeyValueResponseType.MustRetry"/> when the answer could not be had (no leader, a node that did not
    /// answer), and <see cref="KeyValueResponseType.Errored"/> for an empty handle.
    ///
    /// <para>A handle is routed as a rollback is. This node renews a session it holds. Otherwise the handles are
    /// grouped by the leader of their coordinator partition and sent in one call per leader. A leader that does not
    /// hold a session (the leadership moved after the session started) asks each peer for it under a terminal
    /// scope, with all such handles in one call per peer. A session that a peer that did not answer may hold is
    /// answered <see cref="KeyValueResponseType.MustRetry"/>, never <see cref="KeyValueResponseType.DoesNotExist"/>,
    /// because the caller treats the latter as the end of its transaction.</para>
    /// </summary>
    public async Task<KeyValueResponseType[]> LocateAndRenewTransactionLeases(IReadOnlyList<TransactionHandle> handles, CancellationToken cancellationToken)
    {
        KeyValueResponseType[] answers = new KeyValueResponseType[handles.Count];
        if (handles.Count == 0)
            return answers;

        TransactionCoordinator? coordinator = manager?.Coordinator;

        Dictionary<int, List<int>>? byPartition = null;

        for (int i = 0; i < handles.Count; i++)
        {
            TransactionHandle handle = handles[i];

            if (handle.IsEmpty)
            {
                answers[i] = KeyValueResponseType.Errored;
                continue;
            }

            if (coordinator is not null && coordinator.HasSession(handle.TransactionId))
            {
                answers[i] = coordinator.RenewClientLease(handle.TransactionId);
                continue;
            }

            // The session ended here: no other node can hold it.
            if (coordinator is not null && coordinator.HasRetainedOutcome(handle.TransactionId))
            {
                answers[i] = KeyValueResponseType.DoesNotExist;
                continue;
            }

            // A peer asked under a terminal scope answers for the sessions it holds only.
            if (ForwardedRequestScope.IsTerminal)
            {
                answers[i] = KeyValueResponseType.DoesNotExist;
                continue;
            }

            int partitionId = LocateCoordinator(handle.CoordinatorKey);

            byPartition ??= new();
            if (!byPartition.TryGetValue(partitionId, out List<int>? indexes))
                byPartition[partitionId] = indexes = [];

            indexes.Add(i);
        }

        if (byPartition is null)
            return answers;

        Dictionary<string, List<int>>? byLeader = null;
        List<int>? ledHere = null;
        string local = raft.GetLocalEndpoint();

        foreach (KeyValuePair<int, List<int>> group in byPartition)
        {
            if (!raft.Joined || await routing.AmILeaderIfHosted(group.Key, cancellationToken).ConfigureAwait(false))
            {
                ledHere ??= [];
                ledHere.AddRange(group.Value);
                continue;
            }

            string? leader = await routing.TryWaitForLeader(group.Key, cancellationToken).ConfigureAwait(false);
            if (leader is null || leader == local)
            {
                foreach (int index in group.Value)
                    answers[index] = KeyValueResponseType.MustRetry;

                continue;
            }

            byLeader ??= new(StringComparer.Ordinal);
            if (!byLeader.TryGetValue(leader, out List<int>? indexes))
                byLeader[leader] = indexes = [];

            indexes.AddRange(group.Value);
        }

        if (byLeader is not null)
        {
            Task[] forwards = new Task[byLeader.Count];
            int next = 0;

            foreach (KeyValuePair<string, List<int>> group in byLeader)
                forwards[next++] = ForwardLeaseRenewals(group.Key, handles, group.Value, answers, cancellationToken);

            await Task.WhenAll(forwards).ConfigureAwait(false);
        }

        if (ledHere is not null)
        {
            // This node leads the coordinator partition but does not hold the session: it began on a previous leader
            // and stayed there. A node in no cluster has no peer to ask.
            if (raft.Joined && MayProbePeersForOwner)
                await ProbePeersForLeaseRenewals(handles, ledHere, answers, cancellationToken).ConfigureAwait(false);
            else
            {
                foreach (int index in ledHere)
                    answers[index] = KeyValueResponseType.DoesNotExist;
            }
        }

        return answers;
    }

    /// <summary>Sends the renewals of <paramref name="indexes"/> to <paramref name="leader"/> in one call and writes
    /// its answers into <paramref name="answers"/>. A missing answer is <see cref="KeyValueResponseType.MustRetry"/>.</summary>
    private async Task ForwardLeaseRenewals(string leader, IReadOnlyList<TransactionHandle> handles, List<int> indexes, KeyValueResponseType[] answers, CancellationToken cancellationToken)
    {
        TransactionHandle[] batch = new TransactionHandle[indexes.Count];
        for (int i = 0; i < batch.Length; i++)
            batch[i] = handles[indexes[i]];

        KeyValueResponseType[] remote;
        try
        {
            remote = await interNodeCommunication.RenewTransactionLeases(leader, batch, cancellationToken).ConfigureAwait(false);
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            logger.LogWarning(ex, "Renewing {Count} transaction lease(s) through {Leader} failed", batch.Length, leader);
            remote = [];
        }

        for (int i = 0; i < indexes.Count; i++)
            answers[indexes[i]] = i < remote.Length ? remote[i] : KeyValueResponseType.MustRetry;
    }

    /// <summary>
    /// Asks each peer, under a terminal scope, for the sessions of <paramref name="indexes"/> that this leader does not
    /// hold, all of them in one call per peer, and stops asking for a session once a peer takes its renewal. A session
    /// no peer took is <see cref="KeyValueResponseType.DoesNotExist"/> when every peer answered for it, and
    /// <see cref="KeyValueResponseType.MustRetry"/> when one did not: that peer may hold it.
    /// </summary>
    private async Task ProbePeersForLeaseRenewals(IReadOnlyList<TransactionHandle> handles, List<int> indexes, KeyValueResponseType[] answers, CancellationToken cancellationToken)
    {
        using ForwardedRequestScope.Scope terminal = ForwardedRequestScope.EnterTerminal();

        List<int> open = new(indexes);
        bool[] unanswered = new bool[handles.Count];
        string local = raft.GetLocalEndpoint();

        foreach (RaftNode peer in raft.GetNodes())
        {
            if (open.Count == 0)
                break;

            if (peer.Endpoint == local)
                continue;

            TransactionHandle[] batch = new TransactionHandle[open.Count];
            for (int i = 0; i < batch.Length; i++)
                batch[i] = handles[open[i]];

            KeyValueResponseType[] remote;
            try
            {
                remote = await AskPeerAsync(
                    token => interNodeCommunication.RenewTransactionLeases(peer.Endpoint, batch, token),
                    UnansweredResults.RenewTransactionLeases(batch.Length), cancellationToken).ConfigureAwait(false);
            }
            catch (Exception ex) when (ex is not OperationCanceledException)
            {
                logger.LogWarning(ex, "Probing {Peer} for the owner of {Count} transaction session(s) to renew failed; trying the next peer", peer.Endpoint, batch.Length);
                remote = [];
            }

            List<int> stillOpen = new(open.Count);
            for (int i = 0; i < open.Count; i++)
            {
                KeyValueResponseType type = i < remote.Length ? remote[i] : KeyValueResponseType.MustRetry;

                if (type == KeyValueResponseType.Extended)
                {
                    answers[open[i]] = KeyValueResponseType.Extended;
                    continue;
                }

                if (type != KeyValueResponseType.DoesNotExist)
                    unanswered[open[i]] = true;

                stillOpen.Add(open[i]);
            }

            open = stillOpen;
        }

        foreach (int index in open)
            answers[index] = unanswered[index] ? KeyValueResponseType.MustRetry : KeyValueResponseType.DoesNotExist;
    }

    /// <summary>
    /// Routes an operation registration to the node that leads the coordinator partition for
    /// <paramref name="coordinatorKey"/> — the node that holds the session — registering it locally
    /// when this node is that leader and forwarding otherwise.
    /// </summary>
    [AsyncMethodBuilder(typeof(PoolingAsyncValueTaskMethodBuilder<>))]
    public async ValueTask<(OperationRegistrationOutcome outcome, KeyValueResponseType cachedType, long cachedRevision, HLCTimestamp cachedTimestamp, string? recordAnchorKey, TransactionConflictPolicy conflictPolicy)> LocateAndBeginOperation(string coordinatorKey, HLCTimestamp transactionId, TransactionOperationId operationId, OperationKind kind, byte[]? payloadDigest, CancellationToken cancellationToken, int itemCount = 0)
    {
        if (string.IsNullOrEmpty(coordinatorKey))
            return (OperationRegistrationOutcome.RejectedSessionClosed, KeyValueResponseType.Errored, 0, HLCTimestamp.Zero, null, TransactionConflictPolicy.Normal);

        int partitionId = LocateCoordinator(coordinatorKey);

        // The session's owner registers it, whoever leads the coordinator partition now (see OwnsSession).
        bool owner = OwnsSession(transactionId);

        if (owner || !raft.Joined || await routing.AmILeaderIfHosted(partitionId, cancellationToken))
        {
            // This node leads the coordinator partition but did not begin the session: leadership moved after
            // the session began. Offer the registration to the peers, one of which owns it; if none does, the
            // local answer (no such session here) stands.
            if (!owner && raft.Joined && MayProbePeersForOwner)
            {
                (OperationRegistrationOutcome outcome, KeyValueResponseType cachedType, long cachedRevision, HLCTimestamp cachedTimestamp, string? recordAnchorKey, TransactionConflictPolicy conflictPolicy)? served =
                    await ProbePeersForBeginAsync(coordinatorKey, transactionId, operationId, kind, payloadDigest, itemCount, cancellationToken);

                if (served is { } answer)
                    return answer;
            }

            (OperationRegistrationOutcome outcome, KeyValueResponseType cachedType, long cachedRevision, HLCTimestamp cachedTimestamp, string? recordAnchorKey, TransactionConflictPolicy conflictPolicy) local =
                manager.BeginOperation(transactionId, operationId, kind, payloadDigest, itemCount);

            sessionRegistration.Local(SessionRegistrationOp.Begin, IsRegistrationAccepted(local.outcome));
            return local;
        }

        string? leader = await routing.TryWaitForLeader(partitionId, cancellationToken);
        if (leader is null || leader == raft.GetLocalEndpoint())
        {
            sessionRegistration.Unrouted(SessionRegistrationOp.Begin);
            return UnansweredResults.UnroutedRegistration;
        }

        SessionRegistrationForward forward = sessionRegistration.BeginForward(SessionRegistrationOp.Begin);

        try
        {
            (OperationRegistrationOutcome outcome, KeyValueResponseType cachedType, long cachedRevision, HLCTimestamp cachedTimestamp, string? recordAnchorKey, TransactionConflictPolicy conflictPolicy) forwarded =
                await SendRegistration(leader, partitionId, coordinatorKey, transactionId, operationId, kind, payloadDigest, itemCount, cancellationToken);

            forward.Answered(IsRegistrationAccepted(forwarded.outcome));
            return forwarded;
        }
        catch
        {
            forward.Threw();
            throw;
        }
    }

    /// <summary>The peer probe of <see cref="LocateAndBeginOperation"/>. A method of its own because its callback
    /// captures every argument of the registration, and a closure over the parameters of the caller would be
    /// allocated for each operation of a transaction, also when this node owns the session.</summary>
    private Task<(OperationRegistrationOutcome outcome, KeyValueResponseType cachedType, long cachedRevision, HLCTimestamp cachedTimestamp, string? recordAnchorKey, TransactionConflictPolicy conflictPolicy)?> ProbePeersForBeginAsync(
        string coordinatorKey, HLCTimestamp transactionId, TransactionOperationId operationId, OperationKind kind, byte[]? payloadDigest, int itemCount, CancellationToken cancellationToken) =>
        ProbePeersForRegistrationAsync(
            SessionRegistrationOp.Begin,
            peer => SendRegistration(peer, null, coordinatorKey, transactionId, operationId, kind, payloadDigest, itemCount, cancellationToken),
            r => RegistrationProbeStatus(r.outcome, r.cachedType));

    /// <summary>
    /// Sends a registration to <paramref name="node"/>. A registration that gets no answer, or whose send throws,
    /// can have landed: the session then holds a pending record, and this call was its only completer. The caller
    /// reads the answer as a record of an earlier attempt, finds no kept result to complete it with, and returns
    /// <c>MustRetry</c>, as every retry with the same operation id does. Every commit and rollback of the
    /// transaction then waits for that record until its drain deadline. So this node starts the detached release of
    /// the record (<see cref="OperationRegistrar.ReleaseUnansweredRegistration"/>) and answers as for a
    /// registration that could not be routed. Only the node that sent the registration does this: the node above
    /// it gets an answer, and a registration that found no leader was never sent.
    ///
    /// <para><paramref name="ledPartitionId"/> is the coordinator partition when the node was chosen as its leader,
    /// and null when the node is a peer that is asked for itself.</para>
    /// </summary>
    private async Task<(OperationRegistrationOutcome outcome, KeyValueResponseType cachedType, long cachedRevision, HLCTimestamp cachedTimestamp, string? recordAnchorKey, TransactionConflictPolicy conflictPolicy)> SendRegistration(
        string node, int? ledPartitionId, string coordinatorKey, HLCTimestamp transactionId, TransactionOperationId operationId, OperationKind kind, byte[]? payloadDigest, int itemCount, CancellationToken cancellationToken)
    {
        (OperationRegistrationOutcome outcome, KeyValueResponseType cachedType, long cachedRevision, HLCTimestamp cachedTimestamp, string? recordAnchorKey, TransactionConflictPolicy conflictPolicy) answer;

        try
        {
            // Around the send only: the release started below outlives this call and asks the peers one by one.
            using LeaderForwardScope.Scope waiting = ledPartitionId is { } led ? LeaderForwardScope.Enter(raft, node, led) : default;
            answer = ledPartitionId is null
                ? await AskPeerForRegistration(node, coordinatorKey, transactionId, operationId, kind, payloadDigest, itemCount, cancellationToken)
                : await interNodeCommunication.BeginOperation(node, coordinatorKey, transactionId, operationId, kind, payloadDigest, cancellationToken, itemCount);
        }
        catch
        {
            manager.ReleaseUnansweredRegistration(coordinatorKey, transactionId, operationId);
            throw;
        }

        if (!UnansweredResults.IsRegistration(answer.outcome, answer.cachedType, answer.cachedRevision))
            return answer;

        manager.ReleaseUnansweredRegistration(coordinatorKey, transactionId, operationId);
        return UnansweredResults.UnroutedRegistration;
    }

    /// <summary>The send of <see cref="SendRegistration"/> to a peer that is asked for itself. A method of its own, so
    /// that a registration sent to the leader allocates no closure.</summary>
    private Task<(OperationRegistrationOutcome outcome, KeyValueResponseType cachedType, long cachedRevision, HLCTimestamp cachedTimestamp, string? recordAnchorKey, TransactionConflictPolicy conflictPolicy)> AskPeerForRegistration(
        string peer, string coordinatorKey, HLCTimestamp transactionId, TransactionOperationId operationId, OperationKind kind, byte[]? payloadDigest, int itemCount, CancellationToken cancellationToken) =>
        AskPeerAsync(
            token => interNodeCommunication.BeginOperation(peer, coordinatorKey, transactionId, operationId, kind, payloadDigest, token, itemCount),
            UnansweredResults.BeginOperation, cancellationToken);

    /// <summary>
    /// The other node that leads both the coordinator partition for <paramref name="coordinatorKey"/> and the partition
    /// of <paramref name="key"/>, by the belief of this node, or null. An operation on the key can then go there whole.
    /// Null also when this node holds the session, when a leader is not known, and for a request that another node sent
    /// here: the receiver resolves each step of it.
    ///
    /// <para>Reads what this node knows and never waits for a leader. A belief that is wrong costs calls and not
    /// correctness, because the receiver resolves the leaders again and confirms its own leadership.</para>
    /// </summary>
    internal string? FindSharedLeader(string coordinatorKey, HLCTimestamp transactionId, string key, out int keyPartition)
    {
        keyPartition = 0;

        if (!raft.Joined || string.IsNullOrEmpty(key) || OwnsSession(transactionId) || ForwardedRequestScope.IsActive)
            return null;

        int coordinatorPartition = LocateCoordinator(coordinatorKey);
        string? leader = raft.GetPartitionLeaderHint(coordinatorPartition);

        if (string.IsNullOrEmpty(leader) || string.Equals(leader, raft.GetLocalEndpoint(), StringComparison.Ordinal))
            return null;

        if (!routing.TryLocateRange(key, out keyPartition))
            return null;

        return keyPartition == coordinatorPartition || string.Equals(raft.GetPartitionLeaderHint(keyPartition), leader, StringComparison.Ordinal)
            ? leader
            : null;
    }

    /// <summary>Returns the partition id that owns the coordinator session for <paramref name="coordinatorKey"/>.</summary>
    public int LocatePartition(string coordinatorKey) => LocateCoordinator(coordinatorKey);

    /// <summary>The session-registration calls this node has made so far (per node, for tests and diagnostics).</summary>
    internal SessionRegistrationCounts SessionRegistrationCounts => sessionRegistration.Snapshot;

    /// <summary>The wall time this node's forwarded session-registration calls have taken so far (per node, for
    /// tests and diagnostics). Zero unless a listener asked for the duration histogram.</summary>
    internal SessionRegistrationForwardDurations SessionRegistrationForwardDurations => sessionRegistration.DurationSnapshot;

    /// <summary>
    /// A completion that arrived here and was folded into this node's own session table. The inbound landing
    /// point does not route through <see cref="LocateAndCompleteOperation"/>, so it reports the local service
    /// here; without it the local count would miss every completion a peer sent to this node, and the remote
    /// share computed from these counters would be wrong.
    /// </summary>
    internal void CountInboundCompletionServedLocally(bool acknowledged) => sessionRegistration.Local(SessionRegistrationOp.Complete, acknowledged);

    /// <summary>
    /// Opens a completion this node forwards as a receiver, after finding that the sender routed it to a
    /// replica that does not lead the coordinator partition. It is a second hop the sender's routing did not
    /// predict, so it is counted and timed on the node that actually sends it, through the same telemetry the
    /// routed exits use.
    /// </summary>
    internal SessionRegistrationForward BeginInboundCompletionRedirect() =>
        sessionRegistration.BeginForward(SessionRegistrationOp.Complete);

    /// <summary>
    /// True when a registration outcome is an answer from a live session (fresh, already pending, or already
    /// completed) rather than a rejection. Only rejections count as refused: an idempotent re-registration is
    /// a served call, and the counters measure transport cost, not logical operations.
    /// </summary>
    private static bool IsRegistrationAccepted(OperationRegistrationOutcome outcome) =>
        outcome is OperationRegistrationOutcome.New
            or OperationRegistrationOutcome.AlreadyPending
            or OperationRegistrationOutcome.AlreadyCompleted;

    /// <summary>Routes an operation completion to the coordinator-partition leader for <paramref name="coordinatorKey"/>. Returns the acknowledged outcome and the record anchor after the fold, or MustRetry when routing did not deliver the completion.</summary>
    [AsyncMethodBuilder(typeof(PoolingAsyncValueTaskMethodBuilder<>))]
    public async ValueTask<(KeyValueResponseType outcome, string? anchor)> LocateAndCompleteOperation(string coordinatorKey, HLCTimestamp transactionId, TransactionOperationId operationId, OperationCompletionPayload payload, CancellationToken cancellationToken)
    {
        if (string.IsNullOrEmpty(coordinatorKey))
            return (KeyValueResponseType.MustRetry, null);

        int partitionId = LocateCoordinator(coordinatorKey);

        bool owner = OwnsSession(transactionId);

        if (owner || !raft.Joined || await routing.AmILeaderIfHosted(partitionId, cancellationToken))
        {
            // A leader that did not begin the session offers the completion to the peers (see
            // LocateAndBeginOperation), and answers that no node holds the session when none of them does.
            if (!owner)
                return await manager.CompleteWithoutLocalSession(coordinatorKey, transactionId, operationId, payload, cancellationToken);

            (bool acknowledged, string? localAnchor) = manager.FoldCompletion(transactionId, operationId, payload);

            sessionRegistration.Local(SessionRegistrationOp.Complete, acknowledged);
            return acknowledged ? (KeyValueResponseType.Set, localAnchor) : (KeyValueResponseType.MustRetry, null);
        }

        string? leader = await routing.TryWaitForLeader(partitionId, cancellationToken);
        if (leader is null || leader == raft.GetLocalEndpoint())
        {
            sessionRegistration.Unrouted(SessionRegistrationOp.Complete);
            return (KeyValueResponseType.MustRetry, null);
        }

        using LeaderForwardScope.Scope waiting = LeaderForwardScope.Enter(raft, leader, partitionId);
        SessionRegistrationForward forward = sessionRegistration.BeginForward(SessionRegistrationOp.Complete);

        try
        {
            (KeyValueResponseType outcome, string? anchor) forwarded =
                await interNodeCommunication.CompleteOperation(leader, coordinatorKey, transactionId, operationId, payload, cancellationToken);

            forward.Answered(forwarded.outcome == KeyValueResponseType.Set);
            return forwarded;
        }
        catch
        {
            forward.Threw();
            throw;
        }
    }

    /// <summary>
    /// Routes a working-set query to the node that owns the session, which is the leader of the coordinator
    /// partition for <paramref name="coordinatorKey"/> unless the partition changed leader after the session
    /// began. Serves the caller's request and the same request forwarded by another node.
    /// </summary>
    public async Task<TransactionWorkingSet?> LocateAndGetTransactionWorkingSet(string coordinatorKey, HLCTimestamp transactionId, CancellationToken cancellationToken)
    {
        if (string.IsNullOrEmpty(coordinatorKey))
            return null;

        bool owner = OwnsSession(transactionId);

        if (!owner && ForwardedRequestScope.IsTerminal)
            return null;

        int partitionId = LocateCoordinator(coordinatorKey);

        if (owner || !raft.Joined || await routing.AmILeaderIfHosted(partitionId, cancellationToken))
        {
            // A leader that did not begin the session asks the peers first (see LocateAndBeginOperation).
            if (!owner && raft.Joined && MayProbePeersForOwner)
            {
                async Task<(bool Found, TransactionWorkingSet? WorkingSet)> AskPeer(string peer)
                {
                    TransactionWorkingSet? workingSet = await AskPeerAsync(
                        token => interNodeCommunication.GetTransactionWorkingSet(peer, coordinatorKey, transactionId, token),
                        UnansweredResults.GetTransactionWorkingSet, cancellationToken);
                    return (workingSet is not null, workingSet);
                }

                (bool Found, TransactionWorkingSet? WorkingSet)? served = await ProbePeersForRegistrationAsync(
                    SessionRegistrationOp.WorkingSet,
                    AskPeer,
                    r => r.Found ? KeyValueResponseType.Set : KeyValueResponseType.Errored);

                if (served is { } answer)
                    return answer.WorkingSet;
            }

            TransactionWorkingSet? local = manager.GetTransactionWorkingSet(transactionId);

            sessionRegistration.Local(SessionRegistrationOp.WorkingSet, local is not null);
            return local;
        }

        string? leader = await routing.TryWaitForLeader(partitionId, cancellationToken);
        if (leader is null || leader == raft.GetLocalEndpoint())
        {
            sessionRegistration.Unrouted(SessionRegistrationOp.WorkingSet);
            return null;
        }

        using LeaderForwardScope.Scope waiting = LeaderForwardScope.Enter(raft, leader, partitionId);
        SessionRegistrationForward forward = sessionRegistration.BeginForward(SessionRegistrationOp.WorkingSet);

        try
        {
            TransactionWorkingSet? forwarded =
                await interNodeCommunication.GetTransactionWorkingSet(leader, coordinatorKey, transactionId, cancellationToken);

            forward.Answered(forwarded is not null);
            return forwarded;
        }
        catch
        {
            forward.Threw();
            throw;
        }
    }

    /// <summary>
    /// Routes a close-and-snapshot to the node that owns the session, which is the leader of the coordinator
    /// partition for <paramref name="coordinatorKey"/> unless the partition changed leader after the session
    /// began. Serves the caller's request and the same request forwarded by another node.
    /// </summary>
    public async Task<(KeyValueResponseType, TransactionWorkingSet?)> LocateAndCloseTransaction(string coordinatorKey, HLCTimestamp transactionId, CancellationToken cancellationToken)
    {
        if (string.IsNullOrEmpty(coordinatorKey))
            return (KeyValueResponseType.Errored, null);

        // The session's owner closes it, whoever leads the coordinator partition now (see OwnsSession).
        bool owner = OwnsSession(transactionId);

        if (!owner && ForwardedRequestScope.IsTerminal)
            return (KeyValueResponseType.Errored, null);

        int partitionId = LocateCoordinator(coordinatorKey);

        if (owner || !raft.Joined || await routing.AmILeaderIfHosted(partitionId, cancellationToken))
        {
            // A leader that did not begin the session offers the close to the peers first (see
            // LocateAndBeginOperation); the local close answers Errored for a session that is not here.
            if (!owner && raft.Joined && MayProbePeersForOwner)
            {
                SessionOffer<(KeyValueResponseType Type, TransactionWorkingSet? WorkingSet)> offer =
                    await OfferToSessionHolderAsync<(KeyValueResponseType Type, TransactionWorkingSet? WorkingSet)>(
                    coordinatorKey, transactionId,
                    (peer, token) => interNodeCommunication.CloseTransaction(peer, coordinatorKey, transactionId, token),
                    UnansweredResults.CloseTransaction, static r => r.Type, cancellationToken);

                if (offer.Served is { } answer)
                    return answer;

                // A peer that does not hold the session answers Errored, so a MustRetry is the owner's (the session
                // still drains, or another finalize holds it), or the peer was not reached. Neither shows that the
                // session is gone, which is what the local answer would say.
                if (offer.Undecided)
                    return (KeyValueResponseType.MustRetry, null);
            }

            return await manager.CloseTransaction(transactionId, cancellationToken);
        }

        string? leader = await routing.TryWaitForLeader(partitionId, cancellationToken);
        if (leader is null || leader == raft.GetLocalEndpoint())
            return (KeyValueResponseType.MustRetry, null);

        using LeaderForwardScope.Scope waiting = LeaderForwardScope.Enter(raft, leader, partitionId);
        return await interNodeCommunication.CloseTransaction(leader, coordinatorKey, transactionId, cancellationToken);
    }

    /// <summary>
    /// The owner probe for a completion that reached this node as the leader of the coordinator partition
    /// without the session: each peer is offered the completion and answers for itself. Serves both the locally
    /// routed completion and the inter-node landing point, so a participant's completion finds the owner whether
    /// the participant resolved this node itself or another node forwarded it here. The answer is one of:
    /// <list type="bullet">
    /// <item><c>Set</c> and the record anchor: a peer owns the session and folded the completion.</item>
    /// <item><see cref="OperationRegistrar.SessionAbsent"/>: every peer answered that it holds no session.</item>
    /// <item><c>MustRetry</c>: the probe is not admitted at this hop (see <see cref="MayProbePeersForOwner"/>), a
    /// peer did not answer, or the owner did not acknowledge. The owner can be a peer that did not answer.</item>
    /// </list>
    /// Counted as one forward of the completion in this node's registration telemetry, like the other owner probes.
    /// </summary>
    internal async Task<(KeyValueResponseType outcome, string? anchor)> ProbePeersForCompletionAsync(
        string coordinatorKey, HLCTimestamp transactionId, TransactionOperationId operationId, OperationCompletionPayload payload, CancellationToken cancellationToken)
    {
        if (!raft.Joined || !MayProbePeersForOwner)
            return (KeyValueResponseType.MustRetry, null);

        SessionRegistrationForward forward = sessionRegistration.BeginForward(SessionRegistrationOp.Complete);

        try
        {
            // Each peer answers for itself (see ProbePeersForSessionAsync).
            using ForwardedRequestScope.Scope terminal = ForwardedRequestScope.EnterTerminal();

            string local = raft.GetLocalEndpoint();
            bool everyPeerAbsent = true;

            foreach (RaftNode peer in raft.GetNodes())
            {
                if (peer.Endpoint == local)
                    continue;

                try
                {
                    (KeyValueResponseType outcome, string? anchor) answer =
                        await AskPeerAsync(
                            token => interNodeCommunication.CompleteOperation(peer.Endpoint, coordinatorKey, transactionId, operationId, payload, token),
                            UnansweredResults.CompleteOperation, cancellationToken);

                    if (answer.outcome == KeyValueResponseType.Set)
                    {
                        forward.Answered(true);
                        return answer;
                    }

                    // An owner that does not acknowledge (a release it defers) answers MustRetry, as a peer that
                    // could not be reached does. Either way a session can exist.
                    if (answer.outcome != OperationRegistrar.SessionAbsent)
                        everyPeerAbsent = false;
                }
                catch (Exception ex) when (ex is not OperationCanceledException)
                {
                    everyPeerAbsent = false;
                    logger.LogWarning(ex, "Probing {Peer} for the owner of a transaction session failed; trying the next peer", peer.Endpoint);
                }
            }

            forward.Answered(false);
            return (everyPeerAbsent ? OperationRegistrar.SessionAbsent : KeyValueResponseType.MustRetry, null);
        }
        catch
        {
            forward.Threw();
            throw;
        }
    }

    /// <summary>The coordinator key of a session probe. A probed peer answers from its own session table and
    /// routes nothing by the key, which only has to be present.</summary>
    private const string SessionProbeCoordinatorKey = "session-probe";

    /// <summary>
    /// Says whether any node holds the session of <paramref name="transactionId"/>. A session lives on the node
    /// that began its transaction and is never created again, so <see cref="SessionPresence.Absent"/> is final.
    ///
    /// <para>This node answers from its own table when it holds the session or is the only node. Otherwise it asks
    /// its peers (<see cref="FindSessionAsync"/>). A peer that gives no clear answer in time can hold the session, and
    /// the result is then <see cref="SessionPresence.Unanswered"/> with the names of those peers, unless another peer
    /// says that it holds it. The result is <see cref="SessionPresence.Unknown"/> when this node stops before the
    /// question ends. A standalone node has only its witnesses as peers and answers from its own table.</para>
    /// </summary>
    internal async Task<SessionLocation> LocateSessionAsync(HLCTimestamp transactionId, CancellationToken cancellationToken)
    {
        if (OwnsSession(transactionId))
            return new(SessionPresence.Present);

        if (!raft.Joined)
            return new(SessionPresence.Absent);

        if (cancellationToken.IsCancellationRequested)
            return new(SessionPresence.Unknown);

        SessionSearch search = await FindSessionAsync(SessionProbeCoordinatorKey, transactionId, cancellationToken).ConfigureAwait(false);

        if (search.Holder is not null)
            return new(SessionPresence.Present);

        if (search.Unanswered is null)
            return new(SessionPresence.Absent);

        // The transport of a node that stops fails its open calls, and such a failure says nothing about the peer.
        return cancellationToken.IsCancellationRequested
            ? new(SessionPresence.Unknown)
            : new(SessionPresence.Unanswered, search.Unanswered);
    }

    /// <summary>
    /// <see cref="ProbePeersForSessionAsync{T}"/> for a session registration call, counted as one forward of
    /// <paramref name="op"/> in this node's registration telemetry: it is remote traffic the routed exit did not
    /// predict, like an inbound completion redirect, and the transaction waited for it.
    /// </summary>
    private async Task<T?> ProbePeersForRegistrationAsync<T>(SessionRegistrationOp op, Func<string, Task<T>> ask, Func<T, KeyValueResponseType> status) where T : struct
    {
        SessionRegistrationForward forward = sessionRegistration.BeginForward(op);

        try
        {
            T? served = await ProbePeersForSessionAsync(ask, status);

            forward.Answered(served is not null);
            return served;
        }
        catch
        {
            forward.Threw();
            throw;
        }
    }

    /// <summary>
    /// How a peer's answer to a probed registration reads for <see cref="ProbePeersForSessionAsync{T}"/>: a
    /// session the peer does not hold is refused as closed, and a peer that could not route the registration
    /// answers the pending-with-MustRetry pair that <see cref="LocateAndBeginOperation"/> gives an unrouted
    /// call. Neither is an answer from the owner; every other outcome is, rejections included.
    /// </summary>
    private static KeyValueResponseType RegistrationProbeStatus(OperationRegistrationOutcome outcome, KeyValueResponseType cachedType)
    {
        if (outcome == OperationRegistrationOutcome.RejectedSessionClosed)
            return KeyValueResponseType.Errored;

        if (outcome == OperationRegistrationOutcome.AlreadyPending && cachedType == KeyValueResponseType.MustRetry)
            return KeyValueResponseType.MustRetry;

        return KeyValueResponseType.Set;
    }
}
