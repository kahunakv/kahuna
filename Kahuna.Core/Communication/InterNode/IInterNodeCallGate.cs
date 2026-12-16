namespace Kahuna.Server.Communication.Internode;

/// <summary>
/// Decides the fate of each call of <see cref="MemoryInterNodeCommmunication"/>, so a simulation can hold, reorder,
/// duplicate or lose calls between nodes. A call is a request and a reply. The gate admits the request before it
/// runs on the target node, and it releases the reply after the target answered. Each of the two waits can last
/// until the harness decides, so the harness chooses the order in which held calls and held replies arrive.
/// <para>
/// A lost request does not run on the target. A lost reply ran on the target, but the caller does not see the
/// answer. Both give the caller the answer of an unreachable peer, as the gRPC transport does: the typed
/// <c>MustRetry</c> result of the operation, or a retryable failure. The lost reply is the ambiguous outcome that
/// two-phase commit, the redrive and the completion receipts must survive.
/// </para>
/// <para>
/// A caller stops waiting for the target when the caller's token fires or when the target stops, as a gRPC call ends
/// at its deadline or when the process of the peer dies. The caller then gets the answer of an unreachable peer, and
/// the gate learns of it through <see cref="Abandon"/>. The call can go on running on the target.
/// </para>
/// <para>
/// Only calls through a view from <see cref="MemoryInterNodeCommmunication.ForNode"/> pass the gate: the gate needs
/// to know the caller.
/// </para>
/// </summary>
internal interface IInterNodeCallGate
{
    /// <summary>
    /// Admits the request of one call from <paramref name="from"/> to <paramref name="to"/>. The task completes when
    /// the request may arrive, and its ticket says whether it arrives, arrives twice, or is lost.
    /// </summary>
    /// <param name="from">The endpoint of the calling node.</param>
    /// <param name="to">The endpoint of the target node.</param>
    /// <param name="operation">The name of the transport operation, for the record of the run.</param>
    /// <param name="cancellationToken">The caller's token. A cancelled caller stops waiting for the gate.</param>
    ValueTask<InterNodeCallTicket> AdmitAsync(string from, string to, string operation, CancellationToken cancellationToken);

    /// <summary>
    /// Releases the reply of a call. The transport calls it once for each admitted call whose request was not lost,
    /// also when the target was gone by the time the request arrived. The task completes when the reply may arrive.
    /// True: the caller gets the reply. False: the reply is lost.
    /// </summary>
    /// <param name="ticket">The ticket that <see cref="AdmitAsync"/> gave for the call.</param>
    /// <param name="cancellationToken">The caller's token.</param>
    ValueTask<bool> ReleaseReplyAsync(InterNodeCallTicket ticket, CancellationToken cancellationToken);

    /// <summary>
    /// The connection of <paramref name="target"/>: the token fires when that node stops, because a crash or a stop
    /// closes the connections of a server. <see cref="CancellationToken.None"/> when the gate does not know the node.
    /// </summary>
    /// <param name="target">The node that runs the call.</param>
    CancellationToken ConnectionOf(IKahuna target);

    /// <summary>
    /// Ends a call whose caller stopped waiting before the target answered: the caller's token fired, or the
    /// connection of the target closed. The caller gets the answer of an unreachable peer, and the transport does not
    /// call <see cref="ReleaseReplyAsync"/> for the call.
    /// </summary>
    /// <param name="ticket">The ticket that <see cref="AdmitAsync"/> gave for the call.</param>
    /// <param name="call">The call on the target. It can still run.</param>
    /// <param name="connection">The connection of the target, from <see cref="ConnectionOf"/>.</param>
    void Abandon(InterNodeCallTicket ticket, Task call, CancellationToken connection);
}

/// <summary>What happens to the request of one call that a gate admitted.</summary>
internal enum InterNodeCallFate
{
    /// <summary>The request arrives once.</summary>
    Deliver,

    /// <summary>The request never arrives, and the caller gets the answer of an unreachable peer.</summary>
    LoseRequest,

    /// <summary>
    /// The request arrives twice, one copy after the other, as a retransmitted request does. The caller sees the
    /// reply of the first copy.
    /// </summary>
    Duplicate
}

/// <summary>The decision of a gate about one call: its id in the record of the run, and the fate of its request.</summary>
/// <param name="CallId">The id of the call. A gate gives each call a different id.</param>
/// <param name="Fate">The fate of the request.</param>
internal readonly record struct InterNodeCallTicket(long CallId, InterNodeCallFate Fate);
