using System.Collections.Concurrent;
using Kahuna.Server.KeyValues.Data;
using System.Diagnostics.CodeAnalysis;
using Kahuna.Server.KeyValues;
using Kahuna.Server.KeyValues.Transactions.Data;
using Kahuna.Server.KeyValues.Writes;
using Kahuna.Server.Locks;
using Kahuna.Server.Locks.Data;
using Kahuna.Server.Persistence.Pitr;
using Kahuna.Shared.KeyValue;
using Kahuna.Shared.Locks;
using Kahuna.Shared.Sequences;
using Kahuna.Server.Time;
using Kahuna.Server.KeyValues.Ranges;
using Kommander.Time;

namespace Kahuna.Server.Communication.Internode;

/// <summary>
/// Provides inter-node communication functionality using memory-based calls, implementing operations
/// such as locking, unlocking, key-value management, and transactional support among distributed nodes.
/// <para>
/// One instance can serve every node of an in-process cluster. It then does not know which node makes
/// a call, so it cannot drop traffic between two given nodes. For that, give each node its own view
/// from <see cref="ForNode"/>: the views share the node table and the set of blocked links, and each
/// view checks the link from its own node to the target (see <see cref="BlockLink"/>).
/// </para>
/// </summary>
public partial class MemoryInterNodeCommmunication : IInterNodeCommunication
{
    /// <summary>
    /// The state that an instance and all of its views share: the node table and the blocked links.
    /// </summary>
    private sealed class SharedRoutes
    {
        /// <summary>
        /// Routing table mapping node names to their <see cref="IKahuna"/> instances. Volatile, and
        /// defensively copied in <see cref="SetNodes"/>: the request-dispatch methods read it
        /// concurrently from many executor threads, so a caller re-registering nodes mid-run (e.g.
        /// adding a joiner to an already-running cluster) must atomically publish a <b>new</b>
        /// dictionary. Mutating a shared instance during a resize silently drops or corrupts
        /// inter-node RPC delivery between existing members, which manifests as spurious leadership
        /// churn and stalled promotions.
        /// </summary>
        public volatile Dictionary<string, IKahuna>? Nodes;

        /// <summary>
        /// Blocked links as (from, to) endpoint pairs, or null when no link is blocked. The set is
        /// never changed after it is published: a change publishes a new set, so a dispatch reads a
        /// complete snapshot without a lock, and the common case (no filter) costs one null check.
        /// </summary>
        public volatile HashSet<(string From, string To)>? BlockedLinks;

        /// <summary>
        /// Blocked directions as (from, to) endpoint pairs, or null when no direction is blocked. A message from
        /// <c>From</c> to <c>To</c> is lost: the request of a call from <c>From</c>, or the reply of a call that
        /// <c>To</c> made. Published as <see cref="BlockedLinks"/> is.
        /// </summary>
        public volatile HashSet<(string From, string To)>? BlockedDirections;

        /// <summary>Serializes the writers of <see cref="BlockedLinks"/> and <see cref="BlockedDirections"/>. Readers never take it.</summary>
        public readonly object LinkGate = new();

        /// <summary>
        /// The gate that decides the fate of each call between two nodes, or null when calls run inline. Only a
        /// simulation installs one; see <see cref="InstallCallGate"/>.
        /// </summary>
        public volatile IInterNodeCallGate? Gate;
    }

    private readonly SharedRoutes routes;

    /// <summary>The endpoint of the node that calls through this view; null for an unbound instance.</summary>
    private readonly string? localEndpoint;

    public MemoryInterNodeCommmunication()
    {
        routes = new();
    }

    private MemoryInterNodeCommmunication(SharedRoutes routes, string localEndpoint)
    {
        this.routes = routes;
        this.localEndpoint = localEndpoint;
    }

    private int getByRangeCallCount;
    private int beginOperationCallCount;
    private int completeOperationCallCount;
    private int workingSetCallCount;
    private int closeTransactionCallCount;
    private int checkWriteIntentCallCount;
    private int checkManyWriteIntentsCallCount;
    private int existsManyCallCount;
    private int sequenceForwardCallCount;
    private int registeredReadCallCount;

    /// <summary>Number of <c>GetByRange</c> RPCs dispatched to a remote node. Used by multi-range fan-out tests.</summary>
    public int GetByRangeCallCount => Volatile.Read(ref getByRangeCallCount);

    /// <summary>Number of single-key <c>TryCheckWriteIntent</c> RPCs dispatched to a remote node — one per read
    /// key probed at commit time, so it measures the fan-out of the commit-time concurrent-writer probe.</summary>
    public int CheckWriteIntentCallCount => Volatile.Read(ref checkWriteIntentCallCount);

    /// <summary>Number of grouped <c>TryCheckManyWriteIntents</c> RPCs dispatched to a remote node — one per
    /// remote node holding any of the probed keys, however many of its keys the probe covers.</summary>
    public int CheckManyWriteIntentsCallCount => Volatile.Read(ref checkManyWriteIntentsCallCount);

    /// <summary>Number of <c>TryExistsMany</c> RPCs dispatched to a remote node — one per remote node holding
    /// any of the requested keys, so it measures what the same key set costs when grouped by owner.</summary>
    public int ExistsManyCallCount => Volatile.Read(ref existsManyCallCount);

    /// <summary>Sequence operations forwarded to another node, so a test can prove the redirect happened.</summary>
    public int SequenceForwardCallCount => Volatile.Read(ref sequenceForwardCallCount);

    /// <summary>Number of register-remote <c>BeginOperation</c> RPCs dispatched to a remote coordinator node.</summary>
    public int BeginOperationCallCount => Volatile.Read(ref beginOperationCallCount);

    /// <summary>Number of registered reads sent whole to the node that leads the coordinator partition and the key.</summary>
    public int RegisteredReadCallCount => Volatile.Read(ref registeredReadCallCount);

    /// <summary>Number of register-remote <c>CompleteOperation</c> RPCs dispatched to a remote coordinator node.</summary>
    public int CompleteOperationCallCount => Volatile.Read(ref completeOperationCallCount);

    /// <summary>Number of <c>GetTransactionWorkingSet</c> RPCs dispatched to a remote node, the owner probes included.</summary>
    public int WorkingSetCallCount => Volatile.Read(ref workingSetCallCount);

    /// <summary>Number of <c>CloseTransaction</c> RPCs dispatched to a remote node, the owner probes included.</summary>
    public int CloseTransactionCallCount => Volatile.Read(ref closeTransactionCallCount);

    /// <summary>
    /// The clock of the node that calls through this view. The test seams that model a slow peer wait on it. The
    /// node sets it when it is built over this view.
    /// </summary>
    internal NodeClock Clock { get; set; } = NodeClock.System;

    /// <summary>
    /// Installs the gate that decides the fate of each call between two nodes (see <see cref="IInterNodeCallGate"/>),
    /// or removes it with null. The gate is shared with every view from <see cref="ForNode"/>, and only calls through
    /// such a view pass it. A call that is already past the gate is not affected.
    /// </summary>
    internal void InstallCallGate(IInterNodeCallGate? gate) => routes.Gate = gate;

    private volatile bool fenced;

    /// <summary>
    /// Cuts this view off from every node: each later call through it answers as for an unreachable node. A
    /// simulation fences the view of a node that crashed, because the threads of the dead node keep calling
    /// until its disposal ends, and a restarted node under the same endpoint must not share their link. Other
    /// views are not affected.
    /// </summary>
    internal void Fence() => fenced = true;

    /// <summary>
    /// Runs one call on <paramref name="target"/>. Without a gate the call runs inline. With a gate, the request waits
    /// for the gate's admission, then the target is resolved again, because it can have stopped or its link can be
    /// blocked by then. A request that the gate loses, or whose target is gone, gives the caller
    /// <paramref name="unanswered"/>. A duplicated request runs twice, and the caller sees the reply of the first copy.
    /// The reply then waits for the gate, and a lost reply gives the caller <paramref name="unanswered"/> although the
    /// call ran on the target. With a gate, the caller also gets <paramref name="unanswered"/> when its token fires or
    /// the target stops before the call ends (see <see cref="IInterNodeCallGate.Abandon"/>).
    /// <para>
    /// After the call ran, the reply is lost when the direction from the target to this view's node is blocked (see
    /// <see cref="BlockDirection"/>). With a gate, the reply is also lost when the link between the two nodes was
    /// blocked while the call ran.
    /// </para>
    /// </summary>
    private async Task<T> DispatchAsync<T>(
        string node,
        string operation,
        IKahuna target,
        Func<IKahuna, Task<T>> call,
        Func<T> unanswered,
        CancellationToken cancellationToken)
    {
        IInterNodeCallGate? gate = routes.Gate;

        if (localEndpoint is null)
            return await call(target);

        if (gate is null)
        {
            if (routes.BlockedDirections is null)
                return await call(target);

            Task<T> inline = Start(call, target);

            try
            {
                await inline;
            }
            catch (Exception)
            {
                // Observed here and rethrown below by the await of the completed task, unless the reply is lost.
            }

            return ReplyDirectionBlocked(node) ? unanswered() : await inline;
        }

        InterNodeCallTicket ticket = await gate.AdmitAsync(localEndpoint, node, operation, cancellationToken);

        if (ticket.Fate == InterNodeCallFate.LoseRequest)
            return unanswered();

        if (!TryGetNode(node, out IKahuna? current))
        {
            await gate.ReleaseReplyAsync(ticket, cancellationToken);
            return unanswered();
        }

        // The caller stops waiting when its token fires or when the target stops, as a gRPC call ends at its deadline
        // or when the process of the peer dies. The call can go on running on the target.
        CancellationToken connection = gate.ConnectionOf(current);
        Task<T> first = Start(call, current);

        if (!await EndsInTimeAsync(first, cancellationToken, connection))
        {
            gate.Abandon(ticket, first, connection);
            return unanswered();
        }

        if (ticket.Fate == InterNodeCallFate.Duplicate)
        {
            // The caller sees the reply of the first copy only.
            Task<T> second = Start(call, current);

            if (!await EndsInTimeAsync(second, cancellationToken, connection))
            {
                gate.Abandon(ticket, second, connection);
                return unanswered();
            }
        }

        if (!await gate.ReleaseReplyAsync(ticket, cancellationToken))
            return unanswered();

        if (ReplyDirectionBlocked(node) || IsLinkBlockedEitherWay(node))
            return unanswered();

        return await first;

        // A call that throws before it returns its task fails as its task would.
        static Task<T> Start(Func<IKahuna, Task<T>> call, IKahuna target)
        {
            try
            {
                return call(target);
            }
            catch (Exception ex)
            {
                return Task.FromException<T>(ex);
            }
        }
    }

    /// <summary>
    /// Waits for <paramref name="call"/> to end. True when it ended, with its result or its failure, which the caller
    /// then reads from the task. False when <paramref name="caller"/> fired or <paramref name="connection"/> closed
    /// first.
    /// </summary>
    private static async Task<bool> EndsInTimeAsync(Task call, CancellationToken caller, CancellationToken connection)
    {
        try
        {
            if (call.IsCompleted || (!caller.CanBeCanceled && !connection.CanBeCanceled))
            {
                await call;
                return true;
            }

            using CancellationTokenSource stop = CancellationTokenSource.CreateLinkedTokenSource(caller, connection);
            await call.WaitAsync(stop.Token);
        }
        catch (Exception) when (!call.IsCompleted)
        {
            return false;
        }
        catch (Exception)
        {
            // The failure of the call. The caller reads it from the task.
        }

        return true;
    }

    /// <summary>
    /// Sets the nodes for inter-node communication. The map is copied so the published table is never
    /// mutated by the caller after the fact and concurrent readers always observe a complete snapshot.
    /// The table is shared with every view from <see cref="ForNode"/>.
    /// </summary>
    /// <param name="nodes">A dictionary mapping node names to `IKahuna` instances.</param>
    public void SetNodes(Dictionary<string, IKahuna> nodes)
    {
        routes.Nodes = new(nodes);
    }

    /// <summary>
    /// A view of this transport for the node at <paramref name="localEndpoint"/>. The view shares the
    /// node table and the blocked links with this instance and with its other views, and it drops a
    /// call when the link between its node and the target is blocked. The call counters and the test
    /// seams belong to each instance and are not shared.
    /// </summary>
    public MemoryInterNodeCommmunication ForNode(string localEndpoint)
    {
        ArgumentException.ThrowIfNullOrEmpty(localEndpoint);

        return new(routes, localEndpoint);
    }

    /// <summary>
    /// Blocks the link from <paramref name="from"/> to <paramref name="to"/>. A call is a request and a
    /// reply, so a call between the two nodes fails in either direction while the link is blocked. It
    /// fails before it runs, as a call to a node that is not registered does, and gets the answer that
    /// the gRPC transport gives for an unreachable peer (see <see cref="UnansweredResults"/>). A real
    /// network can also lose only the reply after the call ran; a blocked direction (see
    /// <see cref="BlockDirection"/>) and a call gate (see <see cref="InstallCallGate"/>) model that. Only calls
    /// through a view from <see cref="ForNode"/> are checked.
    /// </summary>
    public void BlockLink(string from, string to) => ChangeLink(from, to, block: true);

    /// <summary>Unblocks the link from <paramref name="from"/> to <paramref name="to"/>.</summary>
    public void UnblockLink(string from, string to) => ChangeLink(from, to, block: false);

    /// <summary>
    /// Blocks the direction from <paramref name="from"/> to <paramref name="to"/>. A call from
    /// <paramref name="from"/> to <paramref name="to"/> fails before it runs, as a call over a blocked link does. A
    /// call from <paramref name="to"/> to <paramref name="from"/> runs, and its reply is lost: the caller gets the
    /// answer for an unreachable peer, although the call changed the state of <paramref name="from"/>. Only calls
    /// through a view from <see cref="ForNode"/> are checked.
    /// </summary>
    public void BlockDirection(string from, string to) => ChangeDirection(from, to, block: true);

    /// <summary>Unblocks the direction from <paramref name="from"/> to <paramref name="to"/>.</summary>
    public void UnblockDirection(string from, string to) => ChangeDirection(from, to, block: false);

    /// <summary>Unblocks every link and every direction.</summary>
    public void UnblockAllLinks()
    {
        lock (routes.LinkGate)
        {
            routes.BlockedLinks = null;
            routes.BlockedDirections = null;
        }
    }

    /// <summary>True when the link from <paramref name="from"/> to <paramref name="to"/> is blocked.</summary>
    public bool IsLinkBlocked(string from, string to) =>
        routes.BlockedLinks is { } blocked && blocked.Contains((from, to));

    /// <summary>True when the direction from <paramref name="from"/> to <paramref name="to"/> is blocked.</summary>
    public bool IsDirectionBlocked(string from, string to) =>
        routes.BlockedDirections is { } blocked && blocked.Contains((from, to));

    private bool ReplyDirectionBlocked(string node) =>
        routes.BlockedDirections is { } blocked && blocked.Contains((node, localEndpoint!));

    private bool IsLinkBlockedEitherWay(string node) =>
        routes.BlockedLinks is { } blocked && (blocked.Contains((localEndpoint!, node)) || blocked.Contains((node, localEndpoint!)));

    private void ChangeDirection(string from, string to, bool block)
    {
        ArgumentException.ThrowIfNullOrEmpty(from);
        ArgumentException.ThrowIfNullOrEmpty(to);

        lock (routes.LinkGate)
        {
            HashSet<(string, string)> next = routes.BlockedDirections is { } current ? new(current) : [];

            if (block)
                next.Add((from, to));
            else
                next.Remove((from, to));

            routes.BlockedDirections = next.Count == 0 ? null : next;
        }
    }

    private void ChangeLink(string from, string to, bool block)
    {
        ArgumentException.ThrowIfNullOrEmpty(from);
        ArgumentException.ThrowIfNullOrEmpty(to);

        lock (routes.LinkGate)
        {
            HashSet<(string, string)> next = routes.BlockedLinks is { } current ? new(current) : [];

            if (block)
                next.Add((from, to));
            else
                next.Remove((from, to));

            routes.BlockedLinks = next.Count == 0 ? null : next;
        }
    }

    /// <summary>
    /// Resolves the target node of a call. False when the node is not registered, when the link
    /// between this view's node and the target is blocked in either direction, or when the direction from this
    /// view's node to the target is blocked. On false the call does
    /// not run on the target: an operation with a typed result for an unanswered call returns its
    /// <see cref="UnansweredResults"/> value, and the other operations throw <see cref="Unreachable"/>.
    /// </summary>
    private bool TryGetNode(string node, [NotNullWhen(true)] out IKahuna? kahunaNode)
    {
        Dictionary<string, IKahuna>? current = fenced ? null : routes.Nodes;

        if (current is null || !current.TryGetValue(node, out kahunaNode))
        {
            kahunaNode = null;
            return false;
        }

        if (localEndpoint is not null && routes.BlockedLinks is { } blocked
            && (blocked.Contains((localEndpoint, node)) || blocked.Contains((node, localEndpoint))))
        {
            kahunaNode = null;
            return false;
        }

        if (localEndpoint is not null && routes.BlockedDirections is { } directions && directions.Contains((localEndpoint, node)))
        {
            kahunaNode = null;
            return false;
        }

        return true;
    }

    /// <summary>
    /// The failure of a call whose target is not registered or cannot be reached, for an operation that has
    /// no typed result for that case. On gRPC such an operation lets the transport exception go to the
    /// caller, and <see cref="RetryableFailureClassifier"/> calls it retryable. This exception carries
    /// <see cref="KeyValueResponseType.MustRetry"/>, so the classifier calls it retryable too. The message
    /// names the node and the reason, for the log.
    /// </summary>
    private KahunaServerException Unreachable(string node) =>
        localEndpoint is not null && routes.Nodes is { } current && current.ContainsKey(node)
            ? new($"The node {node} is not reachable from {localEndpoint}: the link between them is blocked.", KeyValueResponseType.MustRetry)
            : new($"The node {node} does not exist.", KeyValueResponseType.MustRetry);
    
    /// <summary>
    /// Attempts to acquire a lock on a resource in a specific node.
    /// </summary>
    /// <param name="node">The target node.</param>
    /// <param name="resource">The resource to lock.</param>
    /// <param name="owner">The owner of the lock.</param>
    /// <param name="expiresMs">The expiration time in milliseconds.</param>
    /// <param name="durability">The durability level of the lock.</param>
    /// <param name="cancellationToken">A token to cancel the operation.</param>
    /// <returns>A tuple containing the lock response type and the lock revision.</returns>
    public async Task<(LockResponseType, long)> TryLock(
        string node, 
        string resource, 
        byte[] owner, 
        int expiresMs, 
        LockDurability durability, 
        CancellationToken cancellationToken
    )
    {
        if (TryGetNode(node, out IKahuna? kahunaNode))
        {
            // Re-enter the locator (like the production gRPC transport does) so a hosting
            // non-leader receiver redirects once to its accurately-resolved local leader instead
            // of running the lock on a follower; the forwarded marker keeps a non-hosting
            // receiver from forwarding onward.
            using ForwardedRequestScope.Scope forwardedScope = ForwardedRequestScope.Enter();

            return await DispatchAsync(node, nameof(TryLock), kahunaNode, target => target.LocateAndTryLock(resource, owner, expiresMs, durability, cancellationToken), static () => UnansweredResults.TryLock, cancellationToken);
        }
        
        return UnansweredResults.TryLock;
    }
    
    /// <summary>
    /// Attempts to extend an existing lock on a resource in a specific node.
    /// </summary>
    /// <param name="node">The target node.</param>
    /// <param name="resource">The resource to extend the lock on.</param>
    /// <param name="owner">The owner of the lock.</param>
    /// <param name="expiresMs">The new expiration time in milliseconds.</param>
    /// <param name="durability">The durability level of the lock.</param>
    /// <param name="cancellationToken">A token to cancel the operation.</param>
    /// <returns>A tuple containing the lock response type and the lock revision.</returns>
    public async Task<(LockResponseType, long)> TryExtendLock(
        string node, 
        string resource, 
        byte[] owner, 
        int expiresMs, 
        LockDurability durability, 
        CancellationToken cancellationToken
    )
    {
        if (TryGetNode(node, out IKahuna? kahunaNode))
        {
            using ForwardedRequestScope.Scope forwardedScope = ForwardedRequestScope.Enter();

            return await DispatchAsync(node, nameof(TryExtendLock), kahunaNode, target => target.LocateAndTryExtendLock(resource, owner, expiresMs, durability, cancellationToken), static () => UnansweredResults.TryExtendLock, cancellationToken);
        }
        
        return UnansweredResults.TryExtendLock;
    }
    
    /// <summary>
    /// Attempts to release a lock on a resource in a specific node.
    /// </summary>
    /// <param name="node">The target node.</param>
    /// <param name="resource">The resource to unlock.</param>
    /// <param name="owner">The owner of the lock.</param>
    /// <param name="durability">The durability level of the lock.</param>
    /// <param name="cancellationToken">A token to cancel the operation.</param>
    /// <returns>The lock response type.</returns>
    public async Task<LockResponseType> TryUnlock(
        string node, 
        string resource, 
        byte[] owner, 
        LockDurability durability, 
        CancellationToken cancellationToken
    )
    {
        if (TryGetNode(node, out IKahuna? kahunaNode))
        {
            using ForwardedRequestScope.Scope forwardedScope = ForwardedRequestScope.Enter();

            return await DispatchAsync(node, nameof(TryUnlock), kahunaNode, target => target.LocateAndTryUnlock(resource, owner, durability, cancellationToken), static () => UnansweredResults.TryUnlock, cancellationToken);
        }
        
        return UnansweredResults.TryUnlock;
    }
    
    /// <summary>
    /// Retrieves information about the lock
    /// </summary>
    /// <param name="node">The target node.</param>
    /// <param name="resource">The resource to retrieve the lock for.</param>
    /// <param name="durability">The durability level of the lock.</param>
    /// <param name="cancellationToken">A token to cancel the operation.</param>
    /// <returns>A tuple containing the lock response type and the lock context.</returns>
    public async Task<(LockResponseType, ReadOnlyLockEntry?)> GetLock(
        string node, 
        string resource, 
        LockDurability durability, 
        CancellationToken cancellationToken
    )
    {
        if (TryGetNode(node, out IKahuna? kahunaNode))
        {
            using ForwardedRequestScope.Scope forwardedScope = ForwardedRequestScope.Enter();

            return await DispatchAsync(node, nameof(GetLock), kahunaNode, target => target.LocateAndGetLock(resource, durability, cancellationToken), static () => UnansweredResults.GetLock, cancellationToken);
        }
        
        return UnansweredResults.GetLock;
    }

    /// <summary>Forwards a sequence create to the node that owns the sequence's partition.</summary>
    public async Task<(SequenceResponseType, long)> CreateSequence(
        string node,
        string name,
        long initialValue,
        long increment,
        long? maxValue,
        int? blockSize,
        SequenceDurability durability,
        CancellationToken cancellationToken
    )
    {
        if (TryGetNode(node, out IKahuna? kahunaNode))
        {
            Interlocked.Increment(ref sequenceForwardCallCount);

            // Re-enter the locator (like the production gRPC transport does) so a hosting non-leader
            // receiver redirects once to its accurately-resolved local leader instead of refusing;
            // the forwarded marker keeps a non-hosting receiver from forwarding onward.
            using ForwardedRequestScope.Scope forwardedScope = ForwardedRequestScope.Enter();

            return await DispatchAsync(node, nameof(CreateSequence), kahunaNode, target => target.LocateAndCreateSequence(name, initialValue, increment, maxValue, blockSize, durability, cancellationToken), static () => UnansweredResults.CreateSequence, cancellationToken);
        }

        return UnansweredResults.CreateSequence;
    }

    /// <summary>Forwards a sequence update to the node that owns the sequence's partition.</summary>
    public async Task<(SequenceResponseType, long)> UpdateSequence(
        string node,
        string name,
        SequenceUpdate update,
        SequenceDurability durability,
        CancellationToken cancellationToken
    )
    {
        if (TryGetNode(node, out IKahuna? kahunaNode))
        {
            Interlocked.Increment(ref sequenceForwardCallCount);

            using ForwardedRequestScope.Scope forwardedScope = ForwardedRequestScope.Enter();

            return await DispatchAsync(node, nameof(UpdateSequence), kahunaNode, target => target.LocateAndUpdateSequence(name, update, durability, cancellationToken), static () => UnansweredResults.UpdateSequence, cancellationToken);
        }

        return UnansweredResults.UpdateSequence;
    }

    /// <summary>Forwards a sequence read to the node that owns the sequence's partition.</summary>
    public async Task<(SequenceResponseType, ReadOnlySequenceEntry?)> GetSequence(
        string node,
        string name,
        SequenceDurability durability,
        CancellationToken cancellationToken
    )
    {
        if (TryGetNode(node, out IKahuna? kahunaNode))
        {
            Interlocked.Increment(ref sequenceForwardCallCount);

            using ForwardedRequestScope.Scope forwardedScope = ForwardedRequestScope.Enter();

            return await DispatchAsync(node, nameof(GetSequence), kahunaNode, target => target.LocateAndGetSequence(name, durability, cancellationToken), static () => UnansweredResults.GetSequence, cancellationToken);
        }

        return UnansweredResults.GetSequence;
    }

    /// <summary>Forwards a single-value allocation to the node that owns the sequence's partition.</summary>
    public async Task<(SequenceResponseType, SequenceAllocation)> NextSequenceValue(
        string node,
        string name,
        string? idempotencyKey,
        SequenceDurability durability,
        CancellationToken cancellationToken
    )
    {
        if (TryGetNode(node, out IKahuna? kahunaNode))
        {
            Interlocked.Increment(ref sequenceForwardCallCount);

            using ForwardedRequestScope.Scope forwardedScope = ForwardedRequestScope.Enter();

            return await DispatchAsync(node, nameof(NextSequenceValue), kahunaNode, target => target.LocateAndNextSequenceValue(name, idempotencyKey, durability, cancellationToken), static () => UnansweredResults.NextSequenceValue, cancellationToken);
        }

        return UnansweredResults.NextSequenceValue;
    }

    /// <summary>Forwards a multi-value allocation to the node that owns the sequence's partition.</summary>
    public async Task<(SequenceResponseType, SequenceAllocation)> ReserveSequenceRange(
        string node,
        string name,
        int count,
        string? idempotencyKey,
        SequenceDurability durability,
        CancellationToken cancellationToken
    )
    {
        if (TryGetNode(node, out IKahuna? kahunaNode))
        {
            Interlocked.Increment(ref sequenceForwardCallCount);

            using ForwardedRequestScope.Scope forwardedScope = ForwardedRequestScope.Enter();

            return await DispatchAsync(node, nameof(ReserveSequenceRange), kahunaNode, target => target.LocateAndReserveSequenceRange(name, count, idempotencyKey, durability, cancellationToken), static () => UnansweredResults.ReserveSequenceRange, cancellationToken);
        }

        return UnansweredResults.ReserveSequenceRange;
    }

    /// <summary>Forwards a sequence delete to the node that owns the sequence's partition.</summary>
    public async Task<SequenceResponseType> DeleteSequence(
        string node,
        string name,
        SequenceDurability durability,
        CancellationToken cancellationToken
    )
    {
        if (TryGetNode(node, out IKahuna? kahunaNode))
        {
            Interlocked.Increment(ref sequenceForwardCallCount);

            using ForwardedRequestScope.Scope forwardedScope = ForwardedRequestScope.Enter();

            return await DispatchAsync(node, nameof(DeleteSequence), kahunaNode, target => target.LocateAndDeleteSequence(name, durability, cancellationToken), static () => UnansweredResults.DeleteSequence, cancellationToken);
        }

        return UnansweredResults.DeleteSequence;
    }

    /// <summary>
    /// 
    /// </summary>
    /// <param name="node"></param>
    /// <param name="transactionId"></param>
    /// <param name="key"></param>
    /// <param name="value"></param>
    /// <param name="compareValue"></param>
    /// <param name="compareRevision"></param>
    /// <param name="flags"></param>
    /// <param name="expiresMs"></param>
    /// <param name="durability"></param>
    /// <param name="cancellationToken"></param>
    /// <returns></returns>
    public async Task<(KeyValueResponseType, long, HLCTimestamp)> TrySetKeyValue(
        string node,
        HLCTimestamp transactionId,
        string key,
        byte[]? value,
        byte[]? compareValue,
        long compareRevision,
        KeyValueFlags flags,
        int expiresMs,
        KeyValueDurability durability,
        long routedGeneration,
        CancellationToken cancellationToken
    )
    {
        if (TryGetNode(node, out IKahuna? kahunaNode))
        {
            using ForwardedRequestScope.Scope forwardedScope = ForwardedRequestScope.Enter();

            return await DispatchAsync(node, nameof(TrySetKeyValue), kahunaNode, target => target.LocateAndTrySetKeyValue(transactionId, key, value, compareValue, compareRevision, flags, expiresMs, durability, cancellationToken, routedGeneration), static () => UnansweredResults.TrySetKeyValue, cancellationToken);
        }

        return UnansweredResults.TrySetKeyValue;
    }

    /// <summary>
    /// 
    /// </summary>
    /// <param name="node"></param>
    /// <param name="items"></param>
    /// <param name="lockSync"></param>
    /// <param name="responses"></param>
    /// <param name="cancellationToken"></param>
    public async Task TrySetManyNodeKeyValue(
        string node, 
        List<KahunaSetKeyValueRequestItem> items, 
        bool checkOnly,
        Lock lockSync, 
        List<KahunaSetKeyValueResponseItem> responses, 
        CancellationToken cancellationToken
    )
    {
        if (TryGetNode(node, out IKahuna? kahunaNode))
        {
            using ForwardedRequestScope.Scope forwardedScope = ForwardedRequestScope.Enter();

            // The check round travels as an ambient marker, as it travels in the wire request on the gRPC hop.
            using SetManyCheckRoundScope.Scope checkScope = SetManyCheckRoundScope.Enter(checkOnly);

            // Hand the receiver the whole batch, as the gRPC transport does: the receiver's batched path
            // keeps every per-item field the single-key tuple cannot carry (the conflict holder, the item's
            // conflict policy) and applies the same group leadership gate the production hop applies.
            List<KahunaSetKeyValueResponseItem>? remote = await DispatchAsync<List<KahunaSetKeyValueResponseItem>?>(
                node,
                nameof(TrySetManyNodeKeyValue),
                kahunaNode,
                async target => await target.LocateAndTrySetManyKeyValue(items, cancellationToken),
                static () => null,
                cancellationToken);

            if (remote is not null)
            {
                lock (lockSync)
                    responses.AddRange(remote);

                return;
            }
        }
        
        UnansweredResults.TrySetManyNodeKeyValue(items, lockSync, responses);
    }
    
    public async Task TryDeleteManyNodeKeyValue(
        string node,
        List<KahunaDeleteKeyValueRequestItem> items,
        Lock lockSync,
        List<KahunaDeleteKeyValueResponseItem> responses,
        CancellationToken cancellationToken
    )
    {
        if (TryGetNode(node, out IKahuna? kahunaNode))
        {
            using ForwardedRequestScope.Scope forwardedScope = ForwardedRequestScope.Enter();

            // The whole batch goes to the receiver, as in TrySetManyNodeKeyValue: a single-key delete cannot carry
            // the flags and the conflict policy of an item, and its answer cannot name the conflict holder.
            List<KahunaDeleteKeyValueResponseItem>? remote = await DispatchAsync<List<KahunaDeleteKeyValueResponseItem>?>(
                node,
                nameof(TryDeleteManyNodeKeyValue),
                kahunaNode,
                async target => await target.LocateAndTryDeleteManyKeyValue(items, cancellationToken),
                static () => null,
                cancellationToken);

            if (remote is not null)
            {
                lock (lockSync)
                    responses.AddRange(remote);

                return;
            }
        }

        UnansweredResults.TryDeleteManyNodeKeyValue(items, lockSync, responses);
    }

    /// <summary>
    /// 
    /// </summary>
    /// <param name="node"></param>
    /// <param name="transactionId"></param>
    /// <param name="key"></param>
    /// <param name="durability"></param>
    /// <param name="cancellationToken"></param>
    /// <returns></returns>
    public async Task<(KeyValueResponseType, long, HLCTimestamp)> TryDeleteKeyValue(
        string node, 
        HLCTimestamp transactionId, 
        string key, 
        KeyValueDurability durability, 
        CancellationToken cancellationToken
    )
    {
        if (TryGetNode(node, out IKahuna? kahunaNode))
        {
            using ForwardedRequestScope.Scope forwardedScope = ForwardedRequestScope.Enter();

            return await DispatchAsync(node, nameof(TryDeleteKeyValue), kahunaNode, target => target.LocateAndTryDeleteKeyValue(transactionId, key, durability, cancellationToken), static () => UnansweredResults.TryDeleteKeyValue, cancellationToken);
        }
        
        return UnansweredResults.TryDeleteKeyValue;
    }

    /// <summary>
    /// 
    /// </summary>
    /// <param name="node"></param>
    /// <param name="transactionId"></param>
    /// <param name="key"></param>
    /// <param name="expiresMs"></param>
    /// <param name="durability"></param>
    /// <param name="cancellationToken"></param>
    /// <returns></returns>
    public async Task<(KeyValueResponseType, long, HLCTimestamp)> TryExtendKeyValue(
        string node, 
        HLCTimestamp transactionId, 
        string key, 
        int expiresMs, 
        KeyValueDurability durability, 
        CancellationToken cancellationToken
    )
    {
        if (TryGetNode(node, out IKahuna? kahunaNode))
        {
            using ForwardedRequestScope.Scope forwardedScope = ForwardedRequestScope.Enter();

            return await DispatchAsync(node, nameof(TryExtendKeyValue), kahunaNode, target => target.LocateAndTryExtendKeyValue(transactionId, key, expiresMs, durability, cancellationToken), static () => UnansweredResults.TryExtendKeyValue, cancellationToken);
        }
        
        return UnansweredResults.TryExtendKeyValue;
    }

    /// <summary>
    /// 
    /// </summary>
    /// <param name="node"></param>
    /// <param name="transactionId"></param>
    /// <param name="key"></param>
    /// <param name="revision"></param>
    /// <param name="durability"></param>
    /// <param name="cancellationToken"></param>
    /// <returns></returns>
    public async Task<(KeyValueResponseType, ReadOnlyKeyValueEntry?)> TryGetValue(
        string node,
        HLCTimestamp transactionId,
        string key,
        long revision,
        HLCTimestamp readTimestamp,
        KeyValueDurability durability,
        CancellationToken cancellationToken,
        KeyValueReadMode readMode = KeyValueReadMode.Default,
        KeyValueIntentWait intentWait = default
    )
    {
        if (TryGetNode(node, out IKahuna? kahunaNode))
        {
            using ForwardedRequestScope.Scope forwardedScope = ForwardedRequestScope.Enter();

            return await DispatchAsync<(KeyValueResponseType, ReadOnlyKeyValueEntry?)>(node, nameof(TryGetValue), kahunaNode, target => target.LocateAndTryGetValue(transactionId, key, revision, readTimestamp, durability, cancellationToken, readMode: readMode, intentWait: intentWait).AsTask(), static () => UnansweredResults.TryGetValue, cancellationToken);
        }

        return UnansweredResults.TryGetValue;
    }

    /// <summary>
    /// 
    /// </summary>
    /// <param name="node"></param>
    /// <param name="transactionId"></param>
    /// <param name="key"></param>
    /// <param name="revision"></param>
    /// <param name="durability"></param>
    /// <param name="cancellationToken"></param>
    /// <returns></returns>
    public async Task<(KeyValueResponseType, ReadOnlyKeyValueEntry?)> TryExistsValue(
        string node,
        HLCTimestamp transactionId,
        string key,
        long revision,
        HLCTimestamp readTimestamp,
        KeyValueDurability durability,
        CancellationToken cancellationToken
    )
    {
        if (TryGetNode(node, out IKahuna? kahunaNode))
        {
            using ForwardedRequestScope.Scope forwardedScope = ForwardedRequestScope.Enter();

            return await DispatchAsync(node, nameof(TryExistsValue), kahunaNode, target => target.LocateAndTryExistsValue(transactionId, key, revision, readTimestamp, durability, cancellationToken), static () => UnansweredResults.TryExistsValue, cancellationToken);
        }

        return UnansweredResults.TryExistsValue;
    }

    public async Task<RegisteredReadAnswer> TryRegisteredRead(string node, RegisteredRead read, CancellationToken cancellationToken)
    {
        if (TryGetNode(node, out IKahuna? kahunaNode))
        {
            Interlocked.Increment(ref registeredReadCallCount);

            using ForwardedRequestScope.Scope forwardedScope = ForwardedRequestScope.Enter();

            return await DispatchAsync(node, nameof(TryRegisteredRead), kahunaNode, target => target.RegisteredReadInbound(read, cancellationToken), static () => UnansweredResults.TryRegisteredRead, cancellationToken);
        }

        return UnansweredResults.TryRegisteredRead;
    }

    public async Task TryGetManyNodeValues(
        string node,
        HLCTimestamp transactionId,
        HLCTimestamp readTimestamp,
        List<(string key, long revision, KeyValueDurability durability)> keys,
        Lock lockSync,
        List<(KeyValueResponseType type, string key, KeyValueDurability durability, ReadOnlyKeyValueEntry? entry)> responses,
        CancellationToken cancellationToken
    )
    {
        if (TryGetNode(node, out IKahuna? kahunaNode))
        {
            using ForwardedRequestScope.Scope forwardedScope = ForwardedRequestScope.Enter();

            List<(KeyValueResponseType type, string key, KeyValueDurability durability, ReadOnlyKeyValueEntry? entry)>? readResponses =
                await DispatchAsync<List<(KeyValueResponseType type, string key, KeyValueDurability durability, ReadOnlyKeyValueEntry? entry)>?>(
                    node,
                    nameof(TryGetManyNodeValues),
                    kahunaNode,
                    async target => await target.LocateAndTryGetManyValues(transactionId, readTimestamp, keys, cancellationToken),
                    static () => null,
                    cancellationToken);

            if (readResponses is null)
            {
                UnansweredResults.TryGetManyNodeValues(keys, lockSync, responses);
                return;
            }

            // Test seam: replace designated per-key results with MustRetry to simulate a per-key routing
            // transient. Only fires when GetManyValuesFault is set by a test.
            if (GetManyValuesFault is not null)
            {
                for (int i = 0; i < readResponses.Count; i++)
                {
                    (_, string key, KeyValueDurability dur, _) = readResponses[i];
                    if (GetManyValuesFault(transactionId, key))
                        readResponses[i] = (KeyValueResponseType.MustRetry, key, dur, null);
                }
            }

            // Test seam: replace designated per-key results with Errored to simulate a dropped actor
            // response (a non-transient, non-confirmed type). Only fires when GetManyValuesErrorFault is set.
            if (GetManyValuesErrorFault is not null)
            {
                for (int i = 0; i < readResponses.Count; i++)
                {
                    (_, string key, KeyValueDurability dur, _) = readResponses[i];
                    if (GetManyValuesErrorFault(transactionId, key))
                        readResponses[i] = (KeyValueResponseType.Errored, key, dur, null);
                }
            }

            AddToReadManyResponses(readResponses, lockSync, responses);
            return;
        }

        UnansweredResults.TryGetManyNodeValues(keys, lockSync, responses);
    }

    /// <remarks>The answers are passed by reference, so they keep their values whatever <paramref name="omitValues"/> says.</remarks>
    public async Task<KeyValueProbeResult[]> TryProbeMany(
        string node,
        HLCTimestamp transactionId,
        HLCTimestamp readTimestamp,
        string[] keys,
        KeyValueProbeLock lockMode,
        int expiresMs,
        KeyValueDurability durability,
        CancellationToken cancellationToken,
        KeyValueReadMode readMode = KeyValueReadMode.Default,
        KeyValueIntentWait intentWait = default,
        bool omitValues = false
    )
    {
        if (TryGetNode(node, out IKahuna? kahunaNode))
        {
            using ForwardedRequestScope.Scope forwardedScope = ForwardedRequestScope.Enter();

            return await DispatchAsync(
                node,
                nameof(TryProbeMany),
                kahunaNode,
                async target =>
                {
                    KeyValueProbeResult[] results = await target.LocateAndTryProbeMany(
                        transactionId, readTimestamp, keys, lockMode, expiresMs, durability, cancellationToken, readMode: readMode, intentWait: intentWait);

                    // Test seam: count the forwarded probes, so a test can prove a remote group travelled as one message.
                    if (ProbeManyForwarded is { } observe)
                        observe(node, keys);

                    return results;
                },
                () => UnansweredResults.TryProbeMany(keys.Length),
                cancellationToken);
        }

        return UnansweredResults.TryProbeMany(keys.Length);
    }

    /// <summary>
    /// Test seam: when set, invoked once per batched probe this transport forwarded, with the target node and the
    /// keys it carried.
    /// </summary>
    public Action<string, string[]>? ProbeManyForwarded { get; set; }

    public async Task<KeyValueProbeRangeResult[]> TryProbeManyRanges(
        string node,
        HLCTimestamp transactionId,
        HLCTimestamp readTimestamp,
        string prefix,
        KeyValueProbeRange[] seeks,
        KeyValueProbeLock lockMode,
        int expiresMs,
        KeyValueDurability durability,
        CancellationToken cancellationToken,
        KeyValueReadMode readMode = KeyValueReadMode.Default
    )
    {
        if (TryGetNode(node, out IKahuna? kahunaNode))
        {
            using ForwardedRequestScope.Scope forwardedScope = ForwardedRequestScope.Enter();

            return await DispatchAsync(
                node,
                nameof(TryProbeManyRanges),
                kahunaNode,
                async target =>
                {
                    KeyValueProbeRangeResult[] results = await target.LocateAndTryProbeManyRanges(
                        transactionId, readTimestamp, prefix, seeks, lockMode, expiresMs, durability, cancellationToken, readMode: readMode);

                    // Test seam: count the forwarded range probes, so a test can prove a remote group travelled as one message.
                    if (ProbeManyRangesForwarded is { } observe)
                        observe(node, seeks);

                    return results;
                },
                () => UnansweredResults.TryProbeManyRanges(seeks.Length),
                cancellationToken);
        }

        return UnansweredResults.TryProbeManyRanges(seeks.Length);
    }

    /// <summary>
    /// Test seam: when set, invoked once per batched range probe this transport forwarded, with the target node and
    /// the seeks it carried.
    /// </summary>
    public Action<string, KeyValueProbeRange[]>? ProbeManyRangesForwarded { get; set; }

    /// <summary>
    /// Test seam: when set, invoked per-key after the remote batch read completes. Returns true to replace
    /// that key's result with <c>MustRetry</c>, simulating a per-key routing transient in a batch read.
    /// </summary>
    public Func<HLCTimestamp, string, bool>? GetManyValuesFault { get; set; }

    /// <summary>
    /// Test seam: when set, invoked per-key after the remote batch read completes. Returns true to replace
    /// that key's result with <c>Errored</c>, simulating a dropped actor response — a non-transient,
    /// non-confirmed type that must still be excluded from the read set rather than folded as "absent".
    /// </summary>
    public Func<HLCTimestamp, string, bool>? GetManyValuesErrorFault { get; set; }

    public async Task TryExistsManyNodeValues(
        string node,
        HLCTimestamp transactionId,
        HLCTimestamp readTimestamp,
        List<(string key, long revision, KeyValueDurability durability)> keys,
        Lock lockSync,
        List<(KeyValueResponseType type, string key, KeyValueDurability durability, ReadOnlyKeyValueEntry? entry)> responses,
        CancellationToken cancellationToken,
        HLCTimestamp lockOwnerId = default
    )
    {
        if (TryGetNode(node, out IKahuna? kahunaNode))
        {
            Interlocked.Increment(ref existsManyCallCount);

            using ForwardedRequestScope.Scope forwardedScope = ForwardedRequestScope.Enter();

            List<(KeyValueResponseType type, string key, KeyValueDurability durability, ReadOnlyKeyValueEntry? entry)>? readResponses =
                await DispatchAsync<List<(KeyValueResponseType type, string key, KeyValueDurability durability, ReadOnlyKeyValueEntry? entry)>?>(
                    node,
                    nameof(TryExistsManyNodeValues),
                    kahunaNode,
                    async target => await target.LocateAndTryExistsManyValues(transactionId, readTimestamp, keys, cancellationToken, lockOwnerId: lockOwnerId),
                    static () => null,
                    cancellationToken);

            if (readResponses is not null)
            {
                AddToReadManyResponses(readResponses, lockSync, responses);
                return;
            }
        }

        UnansweredResults.TryExistsManyNodeValues(keys, lockSync, responses);
    }

    private static void AddToReadManyResponses(
        IEnumerable<(KeyValueResponseType type, string key, KeyValueDurability durability, ReadOnlyKeyValueEntry? entry)> items,
        Lock lockSync,
        List<(KeyValueResponseType type, string key, KeyValueDurability durability, ReadOnlyKeyValueEntry? entry)> responses
    )
    {
        foreach ((KeyValueResponseType type, string key, KeyValueDurability durability, ReadOnlyKeyValueEntry? entry) in items)
        {
            lock (lockSync)
                responses.Add((type, key, durability, entry));
        }
    }

    public async Task<KeyValueResponseType> TryCheckWriteIntentValue(
        string node,
        HLCTimestamp transactionId,
        string key,
        KeyValueDurability durability,
        CancellationToken cancellationToken
    )
    {
        if (TryGetNode(node, out IKahuna? kahunaNode))
        {
            Interlocked.Increment(ref checkWriteIntentCallCount);

            using ForwardedRequestScope.Scope forwardedScope = ForwardedRequestScope.Enter();

            return await DispatchAsync(node, nameof(TryCheckWriteIntentValue), kahunaNode, target => target.LocateAndTryCheckWriteIntent(transactionId, key, durability, cancellationToken), static () => UnansweredResults.TryCheckWriteIntentValue, cancellationToken);
        }

        return UnansweredResults.TryCheckWriteIntentValue;
    }

    public async Task<List<(KeyValueResponseType type, string key, KeyValueDurability durability)>> TryCheckManyWriteIntents(
        string node,
        HLCTimestamp transactionId,
        List<KeyValueConflictProbe> keys,
        CancellationToken cancellationToken
    )
    {
        if (TryGetNode(node, out IKahuna? kahunaNode))
        {
            Interlocked.Increment(ref checkManyWriteIntentsCallCount);

            using ForwardedRequestScope.Scope forwardedScope = ForwardedRequestScope.Enter();

            // The entry the gRPC receiver serves a grouped probe through, so the in-process cluster answers a
            // probe sent to a follower the way a networked one does.
            return await DispatchAsync(node, nameof(TryCheckManyWriteIntents), kahunaNode, target => target.TryCheckManyWriteIntentValuesConfirmed(transactionId, keys, cancellationToken), () => UnansweredResults.TryCheckManyWriteIntents(keys), cancellationToken);
        }

        return UnansweredResults.TryCheckManyWriteIntents(keys);
    }

    /// <summary>
    /// 
    /// </summary>
    /// <param name="node"></param>
    /// <param name="transactionId"></param>
    /// <param name="key"></param>
    /// <param name="expiresMs"></param>
    /// <param name="durability"></param>
    /// <param name="cancellationToken"></param>
    /// <returns></returns>
    public async Task<(KeyValueResponseType, string, KeyValueDurability, HLCTimestamp HolderTransactionId, long BaseRevision)> TryAcquireExclusiveLock(
        string node,
        HLCTimestamp transactionId,
        string key,
        int expiresMs,
        KeyValueDurability durability,
        CancellationToken cancellationToken
    )
    {
        if (TryGetNode(node, out IKahuna? kahunaNode))
        {
            using ForwardedRequestScope.Scope forwardedScope = ForwardedRequestScope.Enter();

            return await DispatchAsync(node, nameof(TryAcquireExclusiveLock), kahunaNode, target => target.LocateAndTryAcquireExclusiveLockObserved(transactionId, key, expiresMs, durability, cancellationToken), () => UnansweredResults.TryAcquireExclusiveLock(key, durability), cancellationToken);
        }

        return UnansweredResults.TryAcquireExclusiveLock(key, durability);
    }

    /// <summary>
    /// 
    /// </summary>
    /// <param name="node"></param>
    /// <param name="transactionId"></param>
    /// <param name="prefixKey"></param>
    /// <param name="expiresMs"></param>
    /// <param name="durability"></param>
    /// <param name="cancellationToken"></param>
    /// <returns></returns>
    public async Task<KeyValueResponseType> TryAcquireExclusivePrefixLock(
        string node, 
        HLCTimestamp transactionId,
        string prefixKey, 
        int expiresMs, 
        KeyValueDurability durability, 
        CancellationToken cancellationToken
    )
    {
        if (TryGetNode(node, out IKahuna? kahunaNode))
        {
            using ForwardedRequestScope.Scope forwardedScope = ForwardedRequestScope.Enter();

            return await DispatchAsync(node, nameof(TryAcquireExclusivePrefixLock), kahunaNode, target => target.LocateAndTryAcquireExclusivePrefixLock(transactionId, prefixKey, expiresMs, durability, cancellationToken), static () => UnansweredResults.TryAcquireExclusivePrefixLock, cancellationToken);
        }
        
        return UnansweredResults.TryAcquireExclusivePrefixLock;
    }

    /// <summary>
    /// 
    /// </summary>
    /// <param name="node"></param>
    /// <param name="transactionId"></param>
    /// <param name="xkeys"></param>
    /// <param name="lockSync"></param>
    /// <param name="responses"></param>
    /// <param name="cancellationToken"></param>
    public async Task TryAcquireNodeExclusiveLocks(
        string node,
        HLCTimestamp transactionId,
        List<(string key, int expiresMs, KeyValueDurability durability)> xkeys,
        Lock lockSync,
        List<(KeyValueResponseType type, string key, KeyValueDurability durability, HLCTimestamp holder, long baseRevision)> responses,
        CancellationToken cancellationToken
    )
    {
        if (TryGetNode(node, out IKahuna? kahunaNode))
        {
            using ForwardedRequestScope.Scope forwardedScope = ForwardedRequestScope.Enter();

            // Acquired one key at a time in the order given, stopping at the first refusal, which is what the
            // remote node does when this same request arrives over gRPC. Taking every key regardless would
            // leave a transaction holding locks past the one it was already refused, so two transactions over
            // the same keys could each end up holding part of the overlap and both abort with nothing done.
            // Order is preserved for the same reason: the caller reports the first refusal it finds.
            List<(KeyValueResponseType type, string key, KeyValueDurability durability, HLCTimestamp holder, long baseRevision)>? acquired =
                await DispatchAsync<List<(KeyValueResponseType type, string key, KeyValueDurability durability, HLCTimestamp holder, long baseRevision)>?>(
                    node,
                    nameof(TryAcquireNodeExclusiveLocks),
                    kahunaNode,
                    async target =>
                    {
                        List<(KeyValueResponseType type, string key, KeyValueDurability durability, HLCTimestamp holder, long baseRevision)> taken = new(xkeys.Count);

                        foreach ((string key, int expiresMs, KeyValueDurability durability) in xkeys)
                        {
                            (KeyValueResponseType type, string keyName, KeyValueDurability keyDurability, HLCTimestamp holder, long baseRevision) =
                                await target.LocateAndTryAcquireExclusiveLockObserved(transactionId, key, expiresMs, durability, cancellationToken);

                            taken.Add((type, keyName, keyDurability, holder, baseRevision));

                            if (type != KeyValueResponseType.Locked)
                                break;
                        }

                        return taken;
                    },
                    static () => null,
                    cancellationToken);

            if (acquired is not null)
            {
                lock (lockSync)
                    responses.AddRange(acquired);

                return;
            }
        }

        UnansweredResults.TryAcquireNodeExclusiveLocks(xkeys, lockSync, responses);
    }

    /// <summary>
    /// 
    /// </summary>
    /// <param name="node"></param>
    /// <param name="transactionId"></param>
    /// <param name="key"></param>
    /// <param name="durability"></param>
    /// <param name="cancellationToken"></param>
    /// <returns></returns>
    public async Task<(KeyValueResponseType, string)> TryReleaseExclusiveLock(
        string node, 
        HLCTimestamp transactionId, 
        string key, 
        KeyValueDurability durability,
        CancellationToken cancellationToken
    )
    {
        if (TryGetNode(node, out IKahuna? kahunaNode))
        {
            using ForwardedRequestScope.Scope forwardedScope = ForwardedRequestScope.Enter();

            return await DispatchAsync(node, nameof(TryReleaseExclusiveLock), kahunaNode, target => target.LocateAndTryReleaseExclusiveLock(transactionId, key, durability, cancellationToken), () => UnansweredResults.TryReleaseExclusiveLock(key), cancellationToken);
        }
        
        return UnansweredResults.TryReleaseExclusiveLock(key);
    }
    
    /// <summary>
    /// 
    /// </summary>
    /// <param name="node"></param>
    /// <param name="transactionId"></param>
    /// <param name="prefixKey"></param>
    /// <param name="expiresMs"></param>
    /// <param name="durability"></param>
    /// <param name="cancellationToken"></param>
    /// <returns></returns>
    /// <exception cref="NotImplementedException"></exception>
    public async Task<KeyValueResponseType> TryReleaseExclusivePrefixLock(
        string node, 
        HLCTimestamp transactionId, 
        string prefixKey, 
        KeyValueDurability durability, 
        CancellationToken cancellationToken
    )
    {
        if (TryGetNode(node, out IKahuna? kahunaNode))
        {
            using ForwardedRequestScope.Scope forwardedScope = ForwardedRequestScope.Enter();

            return await DispatchAsync(node, nameof(TryReleaseExclusivePrefixLock), kahunaNode, target => target.LocateAndTryReleaseExclusivePrefixLock(transactionId, prefixKey, durability, cancellationToken), static () => UnansweredResults.TryReleaseExclusivePrefixLock, cancellationToken);
        }

        return UnansweredResults.TryReleaseExclusivePrefixLock;
    }

    /// <summary>
    /// Optional hook invoked before every <c>TryAcquireRangeLock</c> RPC. Used by tests to inject latency
    /// or cancellation for a specific transaction so the bounded-parallel sweep can be stressed without
    /// needing a real slow participant.
    /// </summary>
    public Func<HLCTimestamp, string, CancellationToken, Task>? AcquireRangeLockHook { get; set; }

    public async Task<(KeyValueResponseType, HLCTimestamp HolderTransactionId)> TryAcquireRangeLock(
        string node,
        HLCTimestamp transactionId,
        string prefix,
        string? startKey, bool startInclusive,
        string? endKey,   bool endInclusive,
        int expiresMs,
        KeyValueDurability durability,
        RangeLockMode mode,
        CancellationToken cancellationToken,
        KeyValueIntentWait intentWait = default
    )
    {
        // Pass the caller's token so an injected delay can honor the renewal-sweep deadline (a slow
        // participant is cancelled at the budget, not merely delayed).
        if (AcquireRangeLockHook is not null)
            await AcquireRangeLockHook(transactionId, prefix, cancellationToken);

        if (TryGetNode(node, out IKahuna? kahunaNode))
        {
            using ForwardedRequestScope.Scope forwardedScope = ForwardedRequestScope.Enter();

            return await DispatchAsync(
                node,
                nameof(TryAcquireRangeLock),
                kahunaNode,
                target => target.LocateAndTryAcquireRangeLock(transactionId, prefix, startKey, startInclusive, endKey, endInclusive, expiresMs, durability, mode, cancellationToken, intentWait: intentWait),
                static () => UnansweredResults.TryAcquireRangeLock,
                cancellationToken);
        }
        return UnansweredResults.TryAcquireRangeLock;
    }

    public Task<(KeyValueResponseType, HLCTimestamp HolderTransactionId)> TryAcquireExclusiveRangeLock(
        string node,
        HLCTimestamp transactionId,
        string prefix,
        string? startKey, bool startInclusive,
        string? endKey, bool endInclusive,
        int expiresMs,
        KeyValueDurability durability,
        CancellationToken cancellationToken
    ) => TryAcquireRangeLock(node, transactionId, prefix, startKey, startInclusive, endKey, endInclusive, expiresMs, durability, RangeLockMode.Exclusive, cancellationToken);

    public async Task<KeyValueResponseType> TryReleaseExclusiveRangeLock(
        string node,
        HLCTimestamp transactionId,
        string prefix,
        string? startKey, bool startInclusive,
        string? endKey, bool endInclusive,
        KeyValueDurability durability,
        CancellationToken cancellationToken,
        int? targetPartitionId = null
    )
    {
        if (TryGetNode(node, out IKahuna? kahunaNode))
        {
            using ForwardedRequestScope.Scope forwardedScope = ForwardedRequestScope.Enter();

            // A partition-pinned release executes on the receiver's own actor state: the sender
            // targeted the node where the lock was acquired, and re-routing through the receiver's
            // locator would misdirect the release after a split/merge cutover moved the bounds.
            return await DispatchAsync(
                node,
                nameof(TryReleaseExclusiveRangeLock),
                kahunaNode,
                target => targetPartitionId is not null
                    ? target.TryReleaseExclusiveRangeLock(transactionId, prefix, startKey, startInclusive, endKey, endInclusive, durability)
                    : target.LocateAndTryReleaseExclusiveRangeLock(transactionId, prefix, startKey, startInclusive, endKey, endInclusive, durability, cancellationToken),
                static () => UnansweredResults.TryReleaseExclusiveRangeLock,
                cancellationToken);
        }
        return UnansweredResults.TryReleaseExclusiveRangeLock;
    }

    /// <summary>
    ///
    /// </summary>
    /// <param name="node"></param>
    /// <param name="transactionId"></param>
    /// <param name="xkeys"></param>
    /// <param name="lockSync"></param>
    /// <param name="responses"></param>
    /// <param name="cancellationToken"></param>
    public async Task TryReleaseNodeExclusiveLocks(
        string node, 
        HLCTimestamp transactionId, 
        List<(string key, KeyValueDurability durability)> xkeys, 
        Lock lockSync, 
        List<(KeyValueResponseType type, string key, KeyValueDurability durability)> responses, 
        CancellationToken cancellationToken
    )
    {
        if (TryGetNode(node, out IKahuna? kahunaNode))
        {
            using ForwardedRequestScope.Scope forwardedScope = ForwardedRequestScope.Enter();

            ConcurrentBag<(KeyValueResponseType type, string key, KeyValueDurability durability)>? bag =
                await DispatchAsync<ConcurrentBag<(KeyValueResponseType type, string key, KeyValueDurability durability)>?>(
                    node,
                    nameof(TryReleaseNodeExclusiveLocks),
                    kahunaNode,
                    async target =>
                    {
                        ConcurrentBag<(KeyValueResponseType type, string key, KeyValueDurability durability)> released = [];

                        foreach ((string key, KeyValueDurability durability) in xkeys)
                        {
                            (KeyValueResponseType type, string _) = await target.LocateAndTryReleaseExclusiveLock(transactionId, key, durability, cancellationToken);
                            released.Add((type, key, durability));
                        }

                        return released;
                    },
                    static () => null,
                    cancellationToken);

            if (bag is not null)
            {
                AddToReleaseLockResponses(bag, lockSync, responses);
                return;
            }
        }
        
        UnansweredResults.TryReleaseNodeExclusiveLocks(xkeys, lockSync, responses);
    }
    
    /// <summary>
    /// 
    /// </summary>
    /// <param name="bag"></param>
    /// <param name="lockSync"></param>
    /// <param name="responses"></param>
    private static void AddToReleaseLockResponses(ConcurrentBag<(KeyValueResponseType type, string key, KeyValueDurability durability)> bag, Lock lockSync, List<(KeyValueResponseType type, string key, KeyValueDurability durability)> responses)
    {
        foreach ((KeyValueResponseType type, string key, KeyValueDurability durability) in bag)
        {
            lock (lockSync)
                responses.Add((type, key, durability));
        }
    }

    /// <summary>
    /// 
    /// </summary>
    /// <param name="node"></param>
    /// <param name="transactionId"></param>
    /// <param name="commitId"></param>
    /// <param name="key"></param>
    /// <param name="durability"></param>
    /// <param name="cancellationToken"></param>
    /// <returns></returns>
    public async Task<(KeyValueResponseType, HLCTimestamp, string, KeyValueDurability)> TryPrepareMutations(
        string node,
        HLCTimestamp transactionId,
        HLCTimestamp commitId,
        string key,
        KeyValueDurability durability,
        long routedGeneration,
        CancellationToken cancellationToken,
        string? recordAnchorKey = null
    )
    {
        if (TryGetNode(node, out IKahuna? kahunaNode))
        {
            using ForwardedRequestScope.Scope forwardedScope = ForwardedRequestScope.Enter();

            return await DispatchAsync(node, nameof(TryPrepareMutations), kahunaNode, target => target.LocateAndTryPrepareMutations(transactionId, commitId, key, durability, cancellationToken, routedGeneration, recordAnchorKey), () => UnansweredResults.TryPrepareMutations(key, durability), cancellationToken);
        }

        return UnansweredResults.TryPrepareMutations(key, durability);
    }

    /// <summary>
    /// 
    /// </summary>
    /// <param name="node"></param>
    /// <param name="transactionId"></param>
    /// <param name="commitId"></param>
    /// <param name="xkeys"></param>
    /// <param name="lockSync"></param>
    /// <param name="responses"></param>
    /// <param name="cancellationToken"></param>
    public async Task TryPrepareNodeMutations(
        string node, 
        HLCTimestamp transactionId,
        HLCTimestamp commitId,
        List<(string key, KeyValueDurability durability)> xkeys, 
        Lock lockSync, 
        List<(KeyValueResponseType type, HLCTimestamp, string key, KeyValueDurability durability)> responses,
        CancellationToken cancellationToken,
        string? recordAnchorKey = null
    )
    {
        if (TryGetNode(node, out IKahuna? kahunaNode))
        {
            using ForwardedRequestScope.Scope forwardedScope = ForwardedRequestScope.Enter();

            ConcurrentBag<(KeyValueResponseType type, HLCTimestamp, string key, KeyValueDurability durability)>? bag =
                await DispatchAsync<ConcurrentBag<(KeyValueResponseType type, HLCTimestamp, string key, KeyValueDurability durability)>?>(
                    node,
                    nameof(TryPrepareNodeMutations),
                    kahunaNode,
                    async target =>
                    {
                        ConcurrentBag<(KeyValueResponseType type, HLCTimestamp, string key, KeyValueDurability durability)> prepared = [];

                        foreach ((string key, KeyValueDurability durability) in xkeys)
                        {
                            (KeyValueResponseType type, HLCTimestamp proposalId, string _, KeyValueDurability _) = await target.LocateAndTryPrepareMutations(transactionId, commitId, key, durability, cancellationToken, 0, recordAnchorKey);
                            prepared.Add((type, proposalId, key, durability));
                        }

                        return prepared;
                    },
                    static () => null,
                    cancellationToken);

            if (bag is not null)
            {
                AddToPrepareMutationsResponses(bag, lockSync, responses);
                return;
            }
        }
        
        UnansweredResults.TryPrepareNodeMutations(xkeys, lockSync, responses);
    }
    
    /// <summary>
    /// 
    /// </summary>
    /// <param name="bag"></param>
    /// <param name="lockSync"></param>
    /// <param name="responses"></param>
    private static void AddToPrepareMutationsResponses(
        ConcurrentBag<(KeyValueResponseType type, HLCTimestamp, string key, KeyValueDurability durability)> bag, 
        Lock lockSync, 
        List<(KeyValueResponseType type, HLCTimestamp, string key, KeyValueDurability durability)> responses
    )
    {
        foreach ((KeyValueResponseType type, HLCTimestamp ticketId, string key, KeyValueDurability durability) in bag)
        {
            lock (lockSync)
                responses.Add((type, ticketId, key, durability));
        }
    }

    /// <summary>
    /// 
    /// </summary>
    /// <param name="node"></param>
    /// <param name="transactionId"></param>
    /// <param name="key"></param>
    /// <param name="ticketId"></param>
    /// <param name="durability"></param>
    /// <param name="cancellationToken"></param>
    /// <returns></returns>
    public async Task<(KeyValueResponseType, long)> TryCommitMutations(
        string node, 
        HLCTimestamp transactionId, 
        string key, 
        HLCTimestamp ticketId, 
        KeyValueDurability durability, 
        CancellationToken cancellationToken
    )
    {
        if (TryGetNode(node, out IKahuna? kahunaNode))
        {
            // Test seam: fail a specific participant's inter-node commit transiently before it reaches the
            // remote leader, so its prepare survives on that leader for recovery to drive — the partial durable
            // commit condition. Returns the retryable signal, never a definite failure.
            if (CommitMutationsFault is not null && CommitMutationsFault(transactionId, key))
                return (KeyValueResponseType.MustRetry, 0);

            // Test seam: let the commit apply on the remote leader (so the value, receipt, and — for an anchor —
            // the durable decision are all installed there) but hide its success from the caller as MustRetry.
            // This models a committed-but-lost/covered response: the coordinator cannot tell the commit landed.
            using ForwardedRequestScope.Scope forwardedScope = ForwardedRequestScope.Enter();

            if (CommitMutationsResponseFault is not null && CommitMutationsResponseFault(transactionId, key))
            {
                await kahunaNode.LocateAndTryCommitMutations(transactionId, key, ticketId, durability, cancellationToken);
                return (KeyValueResponseType.MustRetry, 0);
            }

            return await DispatchAsync(
                node,
                nameof(TryCommitMutations),
                kahunaNode,
                target => target.LocateAndTryCommitMutations(transactionId, key, ticketId, durability, cancellationToken),
                static () => UnansweredResults.TryCommitMutations,
                cancellationToken);
        }

        return UnansweredResults.TryCommitMutations;
    }

    public async Task<bool> DurableOperation(string node, int partitionId, int kind, string logType, byte[] payload, CancellationToken cancellationToken)
    {
        if (TryGetNode(node, out IKahuna? kahunaNode))
        {
            using ForwardedRequestScope.Scope forwardedScope = ForwardedRequestScope.Enter();

            return await DispatchAsync(node, nameof(DurableOperation), kahunaNode, target => target.DurableOperationLocal(partitionId, kind, logType, payload, cancellationToken), () => throw Unreachable(node), cancellationToken);
        }

        throw Unreachable(node);
    }

    /// <summary>Test knob: when false, the typed durable bundle and decision operations answer null exactly as an
    /// older receiver that lacks them does, so the sender's per-entry fallback path can be exercised in-process.</summary>
    internal bool TypedDurableOperations { get; set; } = true;

    public async Task<DurableBundleWireReply?> DurableBundle(
        string node, int partitionId, IReadOnlyList<(string LogType, byte[] Payload)> entries,
        bool terminal, int stage, IReadOnlyList<RangeFence> fences, CancellationToken cancellationToken)
    {
        if (!TypedDurableOperations)
            return null;

        if (TryGetNode(node, out IKahuna? kahunaNode))
        {
            using ForwardedRequestScope.Scope forwardedScope = ForwardedRequestScope.Enter();

            return await DispatchAsync(node, nameof(DurableBundle), kahunaNode, target => target.DurableBundleLocal(partitionId, entries, terminal, stage, fences, cancellationToken), () => throw Unreachable(node), cancellationToken);
        }

        throw Unreachable(node);
    }

    public async Task<DurableDecisionWireReply?> DurableDecision(
        string node, int partitionId, byte[] decisionDelta, HLCTimestamp transactionId, long epoch,
        IReadOnlyList<RangeFence> fences, CancellationToken cancellationToken)
    {
        if (!TypedDurableOperations)
            return null;

        if (TryGetNode(node, out IKahuna? kahunaNode))
        {
            using ForwardedRequestScope.Scope forwardedScope = ForwardedRequestScope.Enter();

            return await DispatchAsync(node, nameof(DurableDecision), kahunaNode, target => target.DurableDecisionLocal(partitionId, decisionDelta, transactionId, epoch, fences, cancellationToken), () => throw Unreachable(node), cancellationToken);
        }

        throw Unreachable(node);
    }

    public async Task<DurableOnePhaseWireReply?> DurableOnePhase(
        string node, int partitionId, byte[] recordInitDelta, byte[] anchorPrepareDelta, byte[] decisionDelta,
        HLCTimestamp transactionId, long epoch, HLCTimestamp opId,
        IReadOnlyList<RangeFence> fences, long expectedTerm, CancellationToken cancellationToken)
    {
        if (!TypedDurableOperations)
            return null;

        if (TryGetNode(node, out IKahuna? kahunaNode))
        {
            using ForwardedRequestScope.Scope forwardedScope = ForwardedRequestScope.Enter();

            return await DispatchAsync(node, nameof(DurableOnePhase), kahunaNode, target => target.DurableOnePhaseLocal(partitionId, recordInitDelta, anchorPrepareDelta, decisionDelta, transactionId, epoch, opId, fences, expectedTerm, cancellationToken), () => throw Unreachable(node), cancellationToken);
        }

        throw Unreachable(node);
    }

    public async Task<bool> ReplicateKeyValueRangePage(string node, int partitionId, byte[] page, CancellationToken cancellationToken)
    {
        if (TryGetNode(node, out IKahuna? kahunaNode))
        {
            using ForwardedRequestScope.Scope forwardedScope = ForwardedRequestScope.Enter();

            // The receiving node applies the page when it leads the destination group, and relays
            // it to the leader it resolves otherwise — the sender only guessed a replica.
            return await DispatchAsync(node, nameof(ReplicateKeyValueRangePage), kahunaNode, target => target.ReplicateKeyValueRangePageOnLeader(partitionId, page, cancellationToken), () => throw Unreachable(node), cancellationToken);
        }

        throw Unreachable(node);
    }

    public async Task<Kahuna.Server.KeyValues.Ranges.RangeHeldHistoryPage> GetRangeHeldHistoryPage(
        string node, int partitionId, string keySpace, string? startKey, string? endKey, IReadOnlyList<HLCTimestamp> pins, HLCTimestamp tombstonesSince, string? cursor, CancellationToken cancellationToken)
    {
        if (TryGetNode(node, out IKahuna? kahunaNode))
        {
            using ForwardedRequestScope.Scope forwardedScope = ForwardedRequestScope.Enter();

            return await DispatchAsync(node, nameof(GetRangeHeldHistoryPage), kahunaNode, target => target.GetRangeHeldHistoryPageLocal(partitionId, keySpace, startKey, endKey, pins, tombstonesSince, cursor, cancellationToken), () => throw Unreachable(node), cancellationToken);
        }

        throw Unreachable(node);
    }

    public async Task<(bool Ok, List<CompletionReceiptRecord> Receipts, byte[] TransactionRecords, byte[] PreparedIntents, byte[] CommittedHeads, bool HasMore, string? NextCursor)> GetRangeTransactionState(string node, int partitionId, string? startKey, string? endKey, KeyValueRangeStateKinds kinds, string? cursor, int maxItems, CancellationToken cancellationToken)
    {
        if (TryGetNode(node, out IKahuna? kahunaNode))
        {
            using ForwardedRequestScope.Scope forwardedScope = ForwardedRequestScope.Enter();

            return await DispatchAsync(node, nameof(GetRangeTransactionState), kahunaNode, target => target.GetRangeTransactionStateLocal(partitionId, startKey, endKey, kinds, cursor, maxItems, cancellationToken), () => throw Unreachable(node), cancellationToken);
        }

        throw Unreachable(node);
    }

    /// <summary>
    /// Optional test hook consulted before every <c>GetStagedBaseVerdicts</c> RPC with the target node and the
    /// requested apply wait. Returning true models a replica whose apply has stalled (its disk paused, its WAL
    /// saturated): the call holds for the requested wait and answers <c>NotApplied</c> for every key, exactly
    /// what such a replica's handler produces when its wait budget runs out.
    /// </summary>
    public Func<string, int, bool>? StagedBaseVerdictsStalledHook { get; set; }

    /// <summary>Every <c>GetStagedBaseVerdicts</c> ask sent through this transport (node, requested wait), so a
    /// test can assert how the fence asked a replica. Null until a test assigns it.</summary>
    public ConcurrentQueue<(string Node, int WaitMs)>? StagedBaseVerdictAsks { get; set; }

    public async Task<(bool Serviced, IReadOnlyList<KeyValueStagedBaseVerdictEntry> Verdicts)> GetStagedBaseVerdicts(string node, int partitionId, HLCTimestamp transactionId, long epoch, IReadOnlyList<string> keys, IReadOnlyList<KeyValueStagedBaseProbe>? probes, int waitMs, CancellationToken cancellationToken)
    {
        StagedBaseVerdictAsks?.Enqueue((node, waitMs));

        if (StagedBaseVerdictsStalledHook is { } stalled && stalled(node, waitMs))
        {
            if (waitMs > 0)
                await Clock.Delay(waitMs, cancellationToken);

            KeyValueStagedBaseVerdictEntry[] notApplied = new KeyValueStagedBaseVerdictEntry[keys.Count];
            for (int i = 0; i < keys.Count; i++)
                notApplied[i] = new KeyValueStagedBaseVerdictEntry(KeyValueStagedBaseVerdict.NotApplied, -1);

            return (true, notApplied);
        }

        if (TryGetNode(node, out IKahuna? kahunaNode))
        {
            using ForwardedRequestScope.Scope forwardedScope = ForwardedRequestScope.Enter();

            return await DispatchAsync(
                node,
                nameof(GetStagedBaseVerdicts),
                kahunaNode,
                target => target.GetStagedBaseVerdictsLocal(partitionId, transactionId, epoch, keys, probes, waitMs, cancellationToken),
                () => throw Unreachable(node),
                cancellationToken);
        }

        throw Unreachable(node);
    }

    public async Task<byte[]?> LookupTransactionRecord(string node, int partitionId, HLCTimestamp transactionId, long epoch, string anchorKey, CancellationToken cancellationToken)
    {
        if (TryGetNode(node, out IKahuna? kahunaNode))
        {
            using ForwardedRequestScope.Scope forwardedScope = ForwardedRequestScope.Enter();

            return await DispatchAsync(node, nameof(LookupTransactionRecord), kahunaNode, target => target.LookupTransactionRecordLocal(partitionId, transactionId, epoch, anchorKey, cancellationToken), () => throw Unreachable(node), cancellationToken);
        }

        throw Unreachable(node);
    }

    /// <summary>
    /// 
    /// </summary>
    /// <param name="node"></param>
    /// <param name="transactionId"></param>
    /// <param name="xkeys"></param>
    /// <param name="lockSync"></param>
    /// <param name="responses"></param>
    /// <param name="cancellationToken"></param>
    public async Task TryCommitNodeMutations(
        string node, 
        HLCTimestamp transactionId, 
        List<(string key, HLCTimestamp ticketId, KeyValueDurability durability)> xkeys, 
        Lock lockSync, 
        List<(KeyValueResponseType type, string key, long, KeyValueDurability durability)> responses,
        CancellationToken cancellationToken
    )
    {
        if (TryGetNode(node, out IKahuna? kahunaNode))
        {
            using ForwardedRequestScope.Scope forwardedScope = ForwardedRequestScope.Enter();

            ConcurrentBag<(KeyValueResponseType, string, long, KeyValueDurability)>? bag =
                await DispatchAsync<ConcurrentBag<(KeyValueResponseType, string, long, KeyValueDurability)>?>(
                    node,
                    nameof(TryCommitNodeMutations),
                    kahunaNode,
                    async target =>
                    {
                        ConcurrentBag<(KeyValueResponseType, string, long, KeyValueDurability)> committed = [];

                        foreach ((string key, HLCTimestamp ticketId, KeyValueDurability durability) in xkeys)
                        {
                            // Same transient fault seam as the single-key inter-node commit: a faulted participant's commit
                            // never reaches the remote leader, so its prepare survives for recovery to drive.
                            if (CommitMutationsFault is not null && CommitMutationsFault(transactionId, key))
                            {
                                committed.Add((KeyValueResponseType.MustRetry, key, 0, durability));
                                continue;
                            }

                            (KeyValueResponseType type, long commitIndex) = await target.LocateAndTryCommitMutations(transactionId, key, ticketId, durability, cancellationToken);
                            committed.Add((type, key, commitIndex, durability));
                        }

                        return committed;
                    },
                    static () => null,
                    cancellationToken);

            if (bag is not null)
            {
                AddToCommitMutationsResponses(bag, lockSync, responses);
                return;
            }
        }
        
        UnansweredResults.TryCommitNodeMutations(xkeys, lockSync, responses);
    }

    /// <summary>
    /// 
    /// </summary>
    /// <param name="bag"></param>
    /// <param name="lockSync"></param>
    /// <param name="responses"></param>
    private static void AddToCommitMutationsResponses(
        ConcurrentBag<(KeyValueResponseType, string, long, KeyValueDurability)> bag, 
        Lock lockSync, 
        List<(KeyValueResponseType type, string key, long, KeyValueDurability durability)> responses
    )
    {
        foreach ((KeyValueResponseType type, string key, long commitIndex, KeyValueDurability durability) in bag)
        {
            lock (lockSync)
                responses.Add((type, key, commitIndex, durability));
        }
    }
    
    /// <summary>
    /// 
    /// </summary>
    /// <param name="node"></param>
    /// <param name="transactionId"></param>
    /// <param name="key"></param>
    /// <param name="ticketId"></param>
    /// <param name="durability"></param>
    /// <param name="cancellationToken"></param>
    /// <returns></returns>
    public async Task<(KeyValueResponseType, long)> TryRollbackMutations(string node, HLCTimestamp transactionId, string key, HLCTimestamp ticketId, KeyValueDurability durability, CancellationToken cancellationToken)
    {
        if (TryGetNode(node, out IKahuna? kahunaNode))
        {
            using ForwardedRequestScope.Scope forwardedScope = ForwardedRequestScope.Enter();

            RollbackObserver?.Invoke(transactionId, key);
            return await DispatchAsync(node, nameof(TryRollbackMutations), kahunaNode, target => target.LocateAndTryRollbackMutations(transactionId, key, ticketId, durability, cancellationToken), static () => UnansweredResults.TryRollbackMutations, cancellationToken);
        }

        return UnansweredResults.TryRollbackMutations;
    }

    /// <summary>
    /// 
    /// </summary>
    /// <param name="node"></param>
    /// <param name="transactionId"></param>
    /// <param name="xkeys"></param>
    /// <param name="lockSync"></param>
    /// <param name="responses"></param>
    /// <param name="cancellationToken"></param>
    public async Task TryRollbackNodeMutations(string node, HLCTimestamp transactionId, List<(string key, HLCTimestamp ticketId, KeyValueDurability durability)> xkeys, Lock lockSync, List<(KeyValueResponseType type, string key, long, KeyValueDurability durability)> responses, CancellationToken cancellationToken)
    {
        if (TryGetNode(node, out IKahuna? kahunaNode))
        {
            using ForwardedRequestScope.Scope forwardedScope = ForwardedRequestScope.Enter();

            ConcurrentBag<(KeyValueResponseType, string, long, KeyValueDurability)>? bag =
                await DispatchAsync<ConcurrentBag<(KeyValueResponseType, string, long, KeyValueDurability)>?>(
                    node,
                    nameof(TryRollbackNodeMutations),
                    kahunaNode,
                    async target =>
                    {
                        ConcurrentBag<(KeyValueResponseType, string, long, KeyValueDurability)> rolledBack = [];

                        foreach ((string key, HLCTimestamp ticketId, KeyValueDurability durability) in xkeys)
                        {
                            RollbackObserver?.Invoke(transactionId, key);
                            (KeyValueResponseType type, long commitIndex) = await target.LocateAndTryRollbackMutations(transactionId, key, ticketId, durability, cancellationToken);
                            rolledBack.Add((type, key, commitIndex, durability));
                        }

                        return rolledBack;
                    },
                    static () => null,
                    cancellationToken);

            if (bag is not null)
            {
                AddToRollbackMutationsResponses(bag, lockSync, responses);
                return;
            }
        }
        
        UnansweredResults.TryRollbackNodeMutations(xkeys, lockSync, responses);
    }
    
    /// <summary>
    /// 
    /// </summary>
    /// <param name="bag"></param>
    /// <param name="lockSync"></param>
    /// <param name="responses"></param>
    private static void AddToRollbackMutationsResponses(
        ConcurrentBag<(KeyValueResponseType, string, long, KeyValueDurability)> bag, 
        Lock lockSync, 
        List<(KeyValueResponseType type, string key, long, KeyValueDurability durability)> responses
    )
    {
        foreach ((KeyValueResponseType type, string key, long commitIndex, KeyValueDurability durability) in bag)
        {
            lock (lockSync)
                responses.Add((type, key, commitIndex, durability));
        }
    }

    /// <summary>
    /// 
    /// </summary>
    /// <param name="node"></param>
    /// <param name="transactionId"></param>
    /// <param name="prefixedKey"></param>
    /// <param name="durability"></param>
    /// <param name="cancellationToken"></param>
    /// <returns></returns>
    public async Task<KeyValueGetByBucketResult> GetByBucket(string node, HLCTimestamp transactionId, string prefixedKey, HLCTimestamp readTimestamp, KeyValueDurability durability, CancellationToken cancellationToken)
    {
        if (TryGetNode(node, out IKahuna? kahunaNode))
        {
            using ForwardedRequestScope.Scope forwardedScope = ForwardedRequestScope.Enter();

            return await DispatchAsync(node, nameof(GetByBucket), kahunaNode, target => target.LocateAndGetByBucket(transactionId, prefixedKey, readTimestamp, durability, cancellationToken), static () => UnansweredResults.GetByBucket, cancellationToken);
        }

        return UnansweredResults.GetByBucket;
    }

    /// <summary>
    /// Test seam: when set, invoked with the start key of each forwarded range read before it is sent. Returns true to
    /// answer the read as an unreachable peer does (<c>MustRetry</c>), so a test can refuse a page in the middle of a
    /// paged walk.
    /// </summary>
    public Func<string?, bool>? GetByRangeFault { get; set; }

    public async Task<KeyValueGetByRangeResult> GetByRange(string node, HLCTimestamp transactionId, string prefix, string? startKey, bool startInclusive, string? endKey, bool endInclusive, int limit, HLCTimestamp readTimestamp, KeyValueDurability durability, CancellationToken cancellationToken, bool snapshotAtLeader = false, KeyValueReadMode readMode = KeyValueReadMode.Default)
    {
        Interlocked.Increment(ref getByRangeCallCount);

        if (GetByRangeFault?.Invoke(startKey) == true)
            return UnansweredResults.GetByRange;

        if (TryGetNode(node, out IKahuna? kahunaNode))
        {
            // This call re-enters the receiving node's locator, so it must carry the
            // forwarded-request marker: a non-hosting receiver answers MustRetry instead of
            // forwarding onward, mirroring the gRPC server-batcher receive path.
            using Kahuna.Server.ForwardedRequestScope.Scope forwardedScope = Kahuna.Server.ForwardedRequestScope.Enter();

            return await DispatchAsync(node, nameof(GetByRange), kahunaNode, target => target.LocateAndGetByRange(transactionId, prefix, startKey, startInclusive, endKey, endInclusive, limit, readTimestamp, durability, cancellationToken, snapshotAtLeader: snapshotAtLeader, readMode: readMode), static () => UnansweredResults.GetByRange, cancellationToken);
        }

        return UnansweredResults.GetByRange;
    }

    /// <summary>
    /// 
    /// </summary>
    /// <param name="node"></param>
    /// <param name="prefixedKey"></param>
    /// <param name="durability"></param>
    /// <param name="cancellationToken"></param>
    /// <returns></returns>
    public async Task<KeyValueGetByBucketResult> ScanByPrefix(string node, string prefixedKey, HLCTimestamp readTimestamp, KeyValueDurability durability, bool includeTombstones, CancellationToken cancellationToken)
    {
        if (TryGetNode(node, out IKahuna? kahunaNode))
            return await DispatchAsync(node, nameof(ScanByPrefix), kahunaNode, target => target.ScanByPrefix(prefixedKey, readTimestamp, durability, includeTombstones), static () => UnansweredResults.ScanByPrefix, cancellationToken);

        return UnansweredResults.ScanByPrefix;
    }

    /// <summary>
    /// 
    /// </summary>
    /// <param name="node"></param>
    /// <param name="options"></param>
    /// <param name="cancellationToken"></param>
    /// <returns></returns>
    public async Task<(KeyValueResponseType, TransactionHandle)> StartTransaction(string node, KeyValueTransactionOptions options, CancellationToken cancellationToken)
    {
        if (TryGetNode(node, out IKahuna? kahunaNode))
        {
            using ForwardedRequestScope.Scope forwardedScope = ForwardedRequestScope.Enter();

            return await DispatchAsync(node, nameof(StartTransaction), kahunaNode, target => target.LocateAndStartTransaction(options, cancellationToken), static () => UnansweredResults.StartTransaction, cancellationToken);
        }

        return UnansweredResults.StartTransaction;
    }

    public async Task<TransactionCommitAnswer> CommitTransaction(string node, TransactionHandle handle, CancellationToken cancellationToken)
    {
        if (TryGetNode(node, out IKahuna? kahunaNode))
        {
            using ForwardedRequestScope.Scope forwardedScope = ForwardedRequestScope.Enter();

            return await DispatchAsync(node, nameof(CommitTransaction), kahunaNode, target => target.LocateAndCommitTransaction(handle, cancellationToken), () => UnansweredResults.CommitTransaction(handle), cancellationToken);
        }

        return UnansweredResults.CommitTransaction(handle);
    }

    public async Task<KeyValueResponseType> RollbackTransaction(string node, TransactionHandle handle, CancellationToken cancellationToken)
    {
        if (TryGetNode(node, out IKahuna? kahunaNode))
        {
            using ForwardedRequestScope.Scope forwardedScope = ForwardedRequestScope.Enter();

            return await DispatchAsync(node, nameof(RollbackTransaction), kahunaNode, target => target.LocateAndRollbackTransaction(handle, cancellationToken), static () => UnansweredResults.RollbackTransaction, cancellationToken);
        }

        return UnansweredResults.RollbackTransaction;
    }

    public async Task<KeyValueResponseType[]> RenewTransactionLeases(string node, IReadOnlyList<TransactionHandle> handles, CancellationToken cancellationToken)
    {
        if (TryGetNode(node, out IKahuna? kahunaNode))
        {
            using ForwardedRequestScope.Scope forwardedScope = ForwardedRequestScope.Enter();

            return await DispatchAsync(
                node,
                nameof(RenewTransactionLeases),
                kahunaNode,
                async target => CopyAnswers(await target.LocateAndRenewTransactionLeases(handles, cancellationToken).ConfigureAwait(false)),
                () => UnansweredResults.RenewTransactionLeases(handles.Count),
                cancellationToken);
        }

        return UnansweredResults.RenewTransactionLeases(handles.Count);
    }

    /// <summary>A copy of the target's answers, so the caller never shares a list with the node that made it, as on
    /// the wire.</summary>
    private static KeyValueResponseType[] CopyAnswers(IReadOnlyList<KeyValueResponseType> answers)
    {
        KeyValueResponseType[] copy = new KeyValueResponseType[answers.Count];
        for (int i = 0; i < copy.Length; i++)
            copy[i] = answers[i];

        return copy;
    }

    public async Task<(OperationRegistrationOutcome outcome, KeyValueResponseType cachedType, long cachedRevision, HLCTimestamp cachedTimestamp, string? recordAnchorKey, TransactionConflictPolicy conflictPolicy)> BeginOperation(string node, string coordinatorKey, HLCTimestamp transactionId, TransactionOperationId operationId, OperationKind kind, byte[]? payloadDigest, CancellationToken cancellationToken, int itemCount = 0)
    {
        if (TryGetNode(node, out IKahuna? kahunaNode))
        {
            Interlocked.Increment(ref beginOperationCallCount);

            if (BeginOperationFault is not null && BeginOperationFault(transactionId, operationId))
                return UnansweredResults.BeginOperation;

            // Route through the locator: the sender may have guessed a coordinator-partition
            // replica that does not hold the session; a hosting non-leader receiver redirects
            // once to its accurately-resolved local leader instead of answering
            // RejectedSessionClosed from the wrong node's session table.
            using ForwardedRequestScope.Scope forwardedScope = ForwardedRequestScope.Enter();

            (OperationRegistrationOutcome outcome, KeyValueResponseType cachedType, long cachedRevision, HLCTimestamp cachedTimestamp, string? recordAnchorKey, TransactionConflictPolicy conflictPolicy) answer =
                await DispatchAsync(
                    node,
                    nameof(BeginOperation),
                    kahunaNode,
                    target => target.LocateAndBeginOperation(coordinatorKey, transactionId, operationId, kind, payloadDigest, itemCount, cancellationToken),
                    static () => UnansweredResults.BeginOperation,
                    cancellationToken);

            if (BeginOperationResponseFault is not null && BeginOperationResponseFault(transactionId, operationId))
                return UnansweredResults.BeginOperation;

            return answer;
        }

        return UnansweredResults.BeginOperation;
    }

    /// <summary>
    /// Test seam: when set and it returns true for a registration, that <see cref="BeginOperation"/> call runs on
    /// the target node and then answers as a call that got no reply. It models a registration that landed while
    /// its answer was lost, which a link cut at the wrong moment produces on the gRPC transport.
    /// </summary>
    public Func<HLCTimestamp, TransactionOperationId, bool>? BeginOperationResponseFault { get; set; }

    /// <summary>
    /// Test seam: when set and it returns true for a registration, that <see cref="BeginOperation"/> call does not
    /// reach the target node and answers as a call that got no reply. It models a registration that was lost on
    /// the way, which the sender cannot tell from one whose answer was lost.
    /// </summary>
    public Func<HLCTimestamp, TransactionOperationId, bool>? BeginOperationFault { get; set; }

    public async Task<(KeyValueResponseType outcome, string? anchor)> CompleteOperation(string node, string coordinatorKey, HLCTimestamp transactionId, TransactionOperationId operationId, OperationCompletionPayload payload, CancellationToken cancellationToken)
    {
        if (TryGetNode(node, out IKahuna? kahunaNode))
        {
            Interlocked.Increment(ref completeOperationCallCount);

            // Test seam: simulate a completion that never reaches the coordinator (the record stays
            // pending) so participant-side retry recovery can be exercised. The throw happens before the
            // coordinator is touched, matching a lost/failed inbound RPC.
            if (CompleteOperationFault is not null && CompleteOperationFault(transactionId, operationId))
                throw new KahunaServerException("Injected completion fault (test seam).");

            // Test seam: simulate a non-throwing "not delivered" response (e.g. a leader swap between
            // the routing decision and the RPC landing) — returns MustRetry without calling the
            // coordinator, exercising the aliasing path that previously returned a silent false-ack.
            if (CompleteOperationRedirectFault is not null && CompleteOperationRedirectFault(transactionId, operationId))
                return (KeyValueResponseType.MustRetry, null);

            // The completion arrives forwarded, as the gRPC transport marks it: the receiver's owner probe runs
            // only within the forward budget, so a probe's own sends cannot start another probe round.
            using ForwardedRequestScope.Scope forwardedScope = ForwardedRequestScope.Enter();

            return await DispatchAsync(node, nameof(CompleteOperation), kahunaNode, target => target.CompleteOperationInbound(coordinatorKey, transactionId, operationId, payload), static () => UnansweredResults.CompleteOperation, cancellationToken);
        }

        return UnansweredResults.CompleteOperation;
    }

    /// <summary>
    /// Test seam: when set and it returns true for a given completion, that <see cref="CompleteOperation"/>
    /// call throws before reaching the coordinator, leaving the operation record pending so a same-id
    /// retry must recover it from the participant cache instead of reapplying the operation.
    /// </summary>
    public Func<HLCTimestamp, TransactionOperationId, bool>? CompleteOperationFault { get; set; }

    /// <summary>
    /// Test seam: when set and it returns true for a given completion, that <see cref="CompleteOperation"/>
    /// call returns <c>(MustRetry, null)</c> without reaching the coordinator, simulating the non-throwing
    /// not-delivered outcome that arises when the target node loses its coordinator-partition leadership
    /// between the routing decision and the RPC landing.
    /// </summary>
    public Func<HLCTimestamp, TransactionOperationId, bool>? CompleteOperationRedirectFault { get; set; }

    /// <summary>
    /// Test seam: when set and it returns true for a given (transaction, key), that inter-node
    /// <see cref="TryCommitMutations"/> call returns <c>MustRetry</c> before reaching the remote leader, so the
    /// participant's prepare survives there. Used to force a partial durable commit — the anchor commits while a
    /// secondary stays pending — and prove recovery drives that surviving prepare to completion.
    /// </summary>
    public Func<HLCTimestamp, string, bool>? CommitMutationsFault { get; set; }

    /// <summary>
    /// When set and it returns true for a given (transactionId, key), the inter-node <see cref="TryCommitMutations"/>
    /// call lets the commit apply on the remote leader — installing the value, receipt, and (for an anchor) the
    /// durable decision record — but returns <c>MustRetry</c> to the caller, hiding the success. Models a
    /// committed-but-lost response so the coordinator must consult the durable record instead of assuming failure.
    /// </summary>
    public Func<HLCTimestamp, string, bool>? CommitMutationsResponseFault { get; set; }

    /// <summary>
    /// When set, invoked for every (transactionId, key) whose rollback is issued over the inter-node transport,
    /// just before it reaches the remote leader. Lets a test observe that a prepared participant's ticket was
    /// actually driven to rollback — as opposed to being orphaned by a rollback that threw before issuing any RPC.
    /// </summary>
    public Action<HLCTimestamp, string>? RollbackObserver { get; set; }

    public async Task<TransactionWorkingSet?> GetTransactionWorkingSet(string node, string coordinatorKey, HLCTimestamp transactionId, CancellationToken cancellationToken)
    {
        if (TryGetNode(node, out IKahuna? kahunaNode))
        {
            Interlocked.Increment(ref workingSetCallCount);

            // Route through the locator, as BeginOperation does: the receiver can be a leader that did not begin
            // the session, or a replica that does not lead, and its own session table answers for neither.
            using ForwardedRequestScope.Scope forwardedScope = ForwardedRequestScope.Enter();

            return await DispatchAsync(node, nameof(GetTransactionWorkingSet), kahunaNode, target => target.LocateAndGetTransactionWorkingSet(coordinatorKey, transactionId, cancellationToken), static () => UnansweredResults.GetTransactionWorkingSet, cancellationToken);
        }

        return UnansweredResults.GetTransactionWorkingSet;
    }

    public async Task<(KeyValueResponseType, TransactionWorkingSet?)> CloseTransaction(string node, string coordinatorKey, HLCTimestamp transactionId, CancellationToken cancellationToken)
    {
        if (TryGetNode(node, out IKahuna? kahunaNode))
        {
            Interlocked.Increment(ref closeTransactionCallCount);

            // Route through the locator, for the reason GetTransactionWorkingSet gives.
            using ForwardedRequestScope.Scope forwardedScope = ForwardedRequestScope.Enter();

            return await DispatchAsync(node, nameof(CloseTransaction), kahunaNode, target => target.LocateAndCloseTransaction(coordinatorKey, transactionId, cancellationToken), static () => UnansweredResults.CloseTransaction, cancellationToken);
        }

        return UnansweredResults.CloseTransaction;
    }

    public async Task<bool> EnsureKeyRangeSeeded(string node, string keySpace, CancellationToken cancellationToken)
    {
        if (TryGetNode(node, out IKahuna? kahunaNode))
        {
            using ForwardedRequestScope.Scope forwardedScope = ForwardedRequestScope.Enter();

            return await DispatchAsync(node, nameof(EnsureKeyRangeSeeded), kahunaNode, target => target.RegisterKeyRangeAsync(keySpace, cancellationToken), () => throw Unreachable(node), cancellationToken);
        }

        throw Unreachable(node);
    }

    public async Task<bool> EnsureKeyRangeRemoved(string node, string keySpace, CancellationToken cancellationToken)
    {
        if (TryGetNode(node, out IKahuna? kahunaNode))
        {
            using ForwardedRequestScope.Scope forwardedScope = ForwardedRequestScope.Enter();

            return await DispatchAsync(node, nameof(EnsureKeyRangeRemoved), kahunaNode, target => target.RemoveKeyRangeAsync(keySpace, cancellationToken), () => throw Unreachable(node), cancellationToken);
        }

        throw Unreachable(node);
    }

    public async Task<List<KeyValueRangeLock>> GetRangeLocks(string node, string keySpace, CancellationToken cancellationToken)
    {
        if (TryGetNode(node, out IKahuna? kahunaNode))
            return await DispatchAsync(node, nameof(GetRangeLocks), kahunaNode, target => target.GetRangeLocks(keySpace), () => throw Unreachable(node), cancellationToken);

        throw Unreachable(node);
    }

    public async Task ImportRangeLocks(string node, string keySpace, List<KeyValueRangeLock> locks, CancellationToken cancellationToken)
    {
        if (TryGetNode(node, out IKahuna? kahunaNode))
        {
            await DispatchAsync(
                node,
                nameof(ImportRangeLocks),
                kahunaNode,
                async target =>
                {
                    await target.ImportRangeLocks(keySpace, locks);
                    return true;
                },
                () => throw Unreachable(node),
                cancellationToken);

            return;
        }

        throw Unreachable(node);
    }

    public async Task<bool> ImportCompletionReceipts(string node, int partitionId, IReadOnlyCollection<CompletionReceiptRecord> receipts, CancellationToken cancellationToken, bool forget = false)
    {
        if (TryGetNode(node, out IKahuna? kahunaNode))
            return await DispatchAsync(
                node,
                nameof(ImportCompletionReceipts),
                kahunaNode,
                target => forget
                    ? target.ForgetCompletionReceiptsReplicated(partitionId, receipts)
                    : target.ImportCompletionReceiptsReplicated(partitionId, receipts),
                () => throw Unreachable(node),
                cancellationToken);

        throw Unreachable(node);
    }

    public async Task<(KeyValueResponseType Type, string HoldId, HLCTimestamp LeaseExpiry)>
        AcquireSnapshotHold(string node, string holderId, HLCTimestamp timestamp, int leaseMs, CancellationToken cancellationToken)
    {
        if (TryGetNode(node, out IKahuna? kahunaNode))
        {
            using ForwardedRequestScope.Scope forwardedScope = ForwardedRequestScope.Enter();

            return await DispatchAsync(node, nameof(AcquireSnapshotHold), kahunaNode, target => target.LocateAndAcquireSnapshotHold(holderId, timestamp, leaseMs, cancellationToken), static () => UnansweredResults.AcquireSnapshotHold, cancellationToken);
        }

        return UnansweredResults.AcquireSnapshotHold;
    }

    public async Task<(KeyValueResponseType Type, HLCTimestamp LeaseExpiry)>
        RenewSnapshotHold(string node, string holdId, int leaseMs, CancellationToken cancellationToken)
    {
        if (TryGetNode(node, out IKahuna? kahunaNode))
        {
            using ForwardedRequestScope.Scope forwardedScope = ForwardedRequestScope.Enter();

            return await DispatchAsync(node, nameof(RenewSnapshotHold), kahunaNode, target => target.LocateAndRenewSnapshotHold(holdId, leaseMs, cancellationToken), static () => UnansweredResults.RenewSnapshotHold, cancellationToken);
        }

        return UnansweredResults.RenewSnapshotHold;
    }

    public async Task<KeyValueResponseType>
        ReleaseSnapshotHold(string node, string holdId, CancellationToken cancellationToken)
    {
        if (TryGetNode(node, out IKahuna? kahunaNode))
        {
            using ForwardedRequestScope.Scope forwardedScope = ForwardedRequestScope.Enter();

            return await DispatchAsync(node, nameof(ReleaseSnapshotHold), kahunaNode, target => target.LocateAndReleaseSnapshotHold(holdId, cancellationToken), static () => UnansweredResults.ReleaseSnapshotHold, cancellationToken);
        }

        return UnansweredResults.ReleaseSnapshotHold;
    }

    public async Task<(KeyValueResponseType Type, HLCTimestamp Floor, int LiveHolds)>
        GetSnapshotFloor(string node, CancellationToken cancellationToken)
    {
        if (TryGetNode(node, out IKahuna? kahunaNode))
        {
            using ForwardedRequestScope.Scope forwardedScope = ForwardedRequestScope.Enter();

            return await DispatchAsync(node, nameof(GetSnapshotFloor), kahunaNode, target => target.GetSnapshotFloor(cancellationToken), static () => UnansweredResults.GetSnapshotFloor, cancellationToken);
        }

        return UnansweredResults.GetSnapshotFloor;
    }

    public async Task<HistoryHoldAnswer> HistoryHold(string node, HistoryHoldRequest request, CancellationToken cancellationToken)
    {
        if (TryGetNode(node, out IKahuna? kahunaNode))
        {
            using ForwardedRequestScope.Scope forwardedScope = ForwardedRequestScope.Enter();

            return await DispatchAsync(node, nameof(HistoryHold), kahunaNode, target => target.HistoryHold(request, cancellationToken), static () => UnansweredResults.HistoryHold, cancellationToken);
        }

        return UnansweredResults.HistoryHold;
    }

    public async Task<IReadOnlyList<string>?> GetAppliedLogTypes(string node, CancellationToken cancellationToken)
    {
        // A node that is gone, or not yet registered here, does not answer.
        if (!TryGetNode(node, out IKahuna? kahunaNode))
            return UnansweredResults.GetAppliedLogTypes;

        using ForwardedRequestScope.Scope forwardedScope = ForwardedRequestScope.Enter();

        return await DispatchAsync(
            node,
            nameof(GetAppliedLogTypes),
            kahunaNode,
            target => Task.FromResult(target.GetAppliedLogTypes()),
            static () => UnansweredResults.GetAppliedLogTypes,
            cancellationToken);
    }

    public async Task<bool> ReportFenceWedge(string node, int partitionId, string key, long headRevision, string reporter, CancellationToken cancellationToken)
    {
        // A node that is gone, or not yet registered here, does not answer.
        if (!TryGetNode(node, out IKahuna? kahunaNode))
            return UnansweredResults.ReportFenceWedge;

        using ForwardedRequestScope.Scope forwardedScope = ForwardedRequestScope.Enter();

        return await DispatchAsync(
            node,
            nameof(ReportFenceWedge),
            kahunaNode,
            target => Task.FromResult(target.ReportFenceWedge(partitionId, key, headRevision, reporter)),
            static () => UnansweredResults.ReportFenceWedge,
            cancellationToken);
    }

    public async Task<(KeyValueResponseType Type, KeyValueApplyFingerprint Fingerprint)>
        GetPartitionApplyFingerprint(string node, int partitionId, CancellationToken cancellationToken)
    {
        if (TryGetNode(node, out IKahuna? kahunaNode))
        {
            using ForwardedRequestScope.Scope forwardedScope = ForwardedRequestScope.Enter();

            return await DispatchAsync(node, nameof(GetPartitionApplyFingerprint), kahunaNode, target => target.GetPartitionApplyFingerprint(partitionId, cancellationToken), static () => UnansweredResults.GetPartitionApplyFingerprint, cancellationToken);
        }

        return UnansweredResults.GetPartitionApplyFingerprint;
    }

    public async Task<BackupPartResult> CaptureBackupPart(
        string node, BackupPartRequest request, IBackupPartSink sink, CancellationToken cancellationToken)
    {
        if (TryGetNode(node, out IKahuna? kahunaNode))
        {
            using ForwardedRequestScope.Scope forwardedScope = ForwardedRequestScope.Enter();

            return await DispatchAsync(node, nameof(CaptureBackupPart), kahunaNode, target => target.CaptureBackupPartAsync(request, sink, cancellationToken), () => throw Unreachable(node), cancellationToken);
        }

        throw Unreachable(node);
    }

    public async Task<(KeyValueResponseType Type, bool Held, long AppliedLogId)>
        GetPreparedIntentPresence(string node, int partitionId, HLCTimestamp transactionId, long epoch, string key, CancellationToken cancellationToken)
    {
        if (TryGetNode(node, out IKahuna? kahunaNode))
        {
            using ForwardedRequestScope.Scope forwardedScope = ForwardedRequestScope.Enter();

            return await DispatchAsync(node, nameof(GetPreparedIntentPresence), kahunaNode, target => target.GetPreparedIntentPresence(partitionId, transactionId, epoch, key, cancellationToken), static () => UnansweredResults.GetPreparedIntentPresence, cancellationToken);
        }

        return UnansweredResults.GetPreparedIntentPresence;
    }

    public async Task<RangeQuiesceAnswer> ConfirmRangeQuiesce(
        string node, int partitionId, string keySpace, string? startKey, string? endKey, HLCTimestamp owner, CancellationToken cancellationToken,
        long sealGeneration = 0, long expectedTerm = 0)
    {
        if (TryGetNode(node, out IKahuna? kahunaNode))
        {
            using ForwardedRequestScope.Scope forwardedScope = ForwardedRequestScope.Enter();

            return await DispatchAsync(node, nameof(ConfirmRangeQuiesce), kahunaNode, target => target.ConfirmRangeQuiesce(partitionId, keySpace, startKey, endKey, owner, cancellationToken, sealGeneration, expectedTerm), static () => UnansweredResults.ConfirmRangeQuiesce, cancellationToken);
        }

        return UnansweredResults.ConfirmRangeQuiesce;
    }

    public async Task<(KeyValueResponseType Type, int Settled, int Decided, int Undecided)> SettleDecidedBlockers(
        string node, int partitionId, IReadOnlyList<string> keys, HLCTimestamp transactionId, long epoch, CancellationToken cancellationToken)
    {
        if (TryGetNode(node, out IKahuna? kahunaNode))
        {
            using ForwardedRequestScope.Scope forwardedScope = ForwardedRequestScope.Enter();

            return await DispatchAsync(node, nameof(SettleDecidedBlockers), kahunaNode, target => target.SettleDecidedBlockers(partitionId, keys, transactionId, epoch, cancellationToken), static () => UnansweredResults.SettleDecidedBlockers, cancellationToken);
        }

        return UnansweredResults.SettleDecidedBlockers;
    }

    /// <summary>
    /// Test seam: when set, invoked with the target node and the partitions of each <see cref="GetScanSnapshot"/> call
    /// before it is sent. A type that is not null is the answer, with a zero timestamp, so a test can play a node of an
    /// older version (<c>DoesNotExist</c>) or a node that does not lead (<c>MustRetry</c>).
    /// </summary>
    public Func<string, IReadOnlyList<int>, KeyValueResponseType?>? ScanSnapshotAnswer { get; set; }

    public async Task<(KeyValueResponseType Type, HLCTimestamp Timestamp)> GetScanSnapshot(
        string node, IReadOnlyList<int> partitionIds, CancellationToken cancellationToken)
    {
        if (ScanSnapshotAnswer?.Invoke(node, partitionIds) is { } answer)
            return (answer, HLCTimestamp.Zero);

        if (TryGetNode(node, out IKahuna? kahunaNode))
        {
            using ForwardedRequestScope.Scope forwardedScope = ForwardedRequestScope.Enter();

            return await DispatchAsync(node, nameof(GetScanSnapshot), kahunaNode, target => target.GetScanSnapshot(partitionIds, cancellationToken), static () => UnansweredResults.GetScanSnapshot, cancellationToken);
        }

        return UnansweredResults.GetScanSnapshot;
    }
}
