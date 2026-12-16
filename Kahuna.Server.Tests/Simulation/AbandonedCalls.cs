namespace Kahuna.Server.Tests.Simulation;

/// <summary>
/// A call that its caller stopped waiting for: what the call was, the step at which the caller stopped, the call, and
/// the connection of the node incarnation that runs it.
/// </summary>
internal sealed record AbandonedCall(string Description, int Step, Task Call, CancellationToken Connection);

/// <summary>
/// The calls of a run that a caller stopped waiting for before they ended. A client and a node stop waiting when their
/// token fires, as a gRPC call ends at its deadline, and when the incarnation that runs the call stops, as a call ends
/// when the process of the server dies. A call on an incarnation that stopped ends with that incarnation, so it is not
/// kept. A call on an incarnation that still runs got the cancelled token of its caller, so it must end too: a call
/// that does not end there is a defect that the caller's timeout hides. <see cref="SimulationInvariants.AbandonedCallsEnd"/>
/// checks it after the heal and the settle.
/// </summary>
internal sealed class AbandonedCalls
{
    private readonly Lock gate = new();

    private readonly List<AbandonedCall> calls = [];

    private readonly Func<int> stepNumber;

    public AbandonedCalls(Func<int> stepNumber) => this.stepNumber = stepNumber;

    /// <summary>
    /// Adds a call that its caller stopped waiting for. <paramref name="connection"/> fires when the incarnation that
    /// runs the call stops. A call that ended, or whose incarnation stopped, is not kept.
    /// </summary>
    public void Add(string description, Task call, CancellationToken connection)
    {
        // No caller awaits the call now, so its failure is observed here.
        _ = call.ContinueWith(
            static task => _ = task.Exception,
            CancellationToken.None,
            TaskContinuationOptions.OnlyOnFaulted | TaskContinuationOptions.ExecuteSynchronously,
            TaskScheduler.Default);

        if (call.IsCompleted || connection.IsCancellationRequested)
            return;

        int step = stepNumber();

        lock (gate)
            calls.Add(new AbandonedCall(description, step, call, connection));
    }

    /// <summary>
    /// The calls that still run on an incarnation that did not stop, in the order in which their callers stopped
    /// waiting.
    /// </summary>
    public IReadOnlyList<AbandonedCall> StillRunning()
    {
        lock (gate)
        {
            calls.RemoveAll(static call => call.Call.IsCompleted || call.Connection.IsCancellationRequested);
            return calls.ToArray();
        }
    }
}
