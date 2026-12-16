namespace Kahuna.Server.Tests.Simulation;

/// <summary>
/// The connection of a client of a simulation run to one incarnation of a node. A call through it ends for the client
/// when the client's token fires or when the incarnation stops, as a gRPC call ends at its deadline or when the process
/// of the server dies. The call can go on running on the node. A call that the client stopped waiting for while the
/// incarnation still runs goes to <see cref="AbandonedCalls"/>, because it must still end there.
/// </summary>
internal sealed class SimulatedNodeConnection
{
    private readonly AbandonedCalls abandoned;

    private readonly string? label;

    /// <param name="node">The node, with the incarnation that runs now.</param>
    /// <param name="abandoned">The calls of the run that a caller stopped waiting for.</param>
    /// <param name="label">What the calls are for, such as the plan action that started them, for the journal.</param>
    public SimulatedNodeConnection(KahunaSimulationNode node, AbandonedCalls abandoned, string? label)
        : this(
            node.Node?.Kahuna ?? throw new InvalidOperationException($"Node {node.Index} has no incarnation."),
            node.Index, node.Incarnation, abandoned, label, node.Connection)
    {
    }

    /// <param name="kahuna">The incarnation.</param>
    /// <param name="nodeIndex">The index of the node.</param>
    /// <param name="incarnation">The number of the incarnation.</param>
    /// <param name="abandoned">The calls of the run that a caller stopped waiting for.</param>
    /// <param name="label">What the calls are for, for the journal.</param>
    /// <param name="closed">Fires when the incarnation stops.</param>
    public SimulatedNodeConnection(IKahuna kahuna, int nodeIndex, int incarnation, AbandonedCalls abandoned, string? label, CancellationToken closed)
    {
        Kahuna = kahuna;
        NodeIndex = nodeIndex;
        Incarnation = incarnation;
        Closed = closed;
        this.abandoned = abandoned;
        this.label = label;
    }

    /// <summary>The incarnation that the connection reaches.</summary>
    public IKahuna Kahuna { get; }

    public int NodeIndex { get; }

    public int Incarnation { get; }

    /// <summary>Fires when the incarnation stops.</summary>
    public CancellationToken Closed { get; }

    /// <inheritdoc cref="CallAsync{T}(string, Func{IKahuna, Task{T}}, CancellationToken)"/>
    public Task<T> CallAsync<T>(string operation, Func<IKahuna, ValueTask<T>> call, CancellationToken cancellationToken) =>
        CallAsync(operation, kahuna => call(kahuna).AsTask(), cancellationToken);

    /// <summary>
    /// Runs <paramref name="call"/> on the incarnation, and answers its result. Throws
    /// <see cref="NodeConnectionClosedException"/> when the incarnation stopped before the call ended, and
    /// <see cref="OperationCanceledException"/> when <paramref name="cancellationToken"/> fired first.
    /// </summary>
    /// <param name="operation">The name of the call, for the journal.</param>
    /// <param name="call">The call. It gets <see cref="Kahuna"/>, and it passes the client's token on.</param>
    /// <param name="cancellationToken">The client's token.</param>
    public async Task<T> CallAsync<T>(string operation, Func<IKahuna, Task<T>> call, CancellationToken cancellationToken)
    {
        if (Closed.IsCancellationRequested)
            throw new NodeConnectionClosedException(NodeIndex, Incarnation);

        Task<T> running;

        try
        {
            running = call(Kahuna);
        }
        catch (Exception ex)
        {
            running = Task.FromException<T>(ex);
        }

        if (!running.IsCompleted)
        {
            using CancellationTokenSource stop = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken, Closed);

            try
            {
                await running.WaitAsync(stop.Token).ConfigureAwait(false);
            }
            catch (OperationCanceledException) when (!running.IsCompleted)
            {
                abandoned.Add($"{label ?? "unlabeled"}: {operation} through node {NodeIndex} incarnation {Incarnation}", running, Closed);

                if (Closed.IsCancellationRequested)
                    throw new NodeConnectionClosedException(NodeIndex, Incarnation);

                throw;
            }
            catch (Exception)
            {
                // The failure of the call, thrown again below.
            }
        }

        return await running.ConfigureAwait(false);
    }
}

/// <summary>
/// The connection of a client to a node incarnation closed before a call ended, because the incarnation stopped. The
/// outcome of the call is not known, as after a timeout, so the client handles it as one.
/// </summary>
internal sealed class NodeConnectionClosedException(int nodeIndex, int incarnation)
    : OperationCanceledException($"The connection to node {nodeIndex} closed: incarnation {incarnation} stopped.");
