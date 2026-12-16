using Kahuna.Server.Communication.Internode;

namespace Kahuna.Server.Tests.Simulation;

/// <summary>A fault that <see cref="SimulatedCallGate"/> applies to an inter-node call.</summary>
internal enum CallFault
{
    /// <summary>The request waits until the harness delivers it.</summary>
    HoldRequest,

    /// <summary>The request never reaches the target. The caller sees the answer of an unreachable node.</summary>
    LoseRequest,

    /// <summary>The request reaches the target twice. The caller sees the reply of the first copy.</summary>
    Duplicate,

    /// <summary>The call runs on the target, and its reply waits until the harness delivers it.</summary>
    HoldReply,

    /// <summary>The call runs on the target, and its reply never reaches the caller.</summary>
    LoseReply,
}

/// <summary>One action of <see cref="SimulatedCallGate"/> on one call, in the order it happened.</summary>
internal sealed record CallGateEvent(long CallId, long Sequence, string From, string To, string Operation, string Action)
{
    public override string ToString() => $"#{Sequence} call {CallId} {From} -> {To} {Operation}: {Action}";
}

/// <summary>A call that waits for the harness, as the harness sees it.</summary>
internal sealed record HeldCall(long CallId, string From, string To, string Operation, bool IsReply);

/// <summary>
/// The call gate of a simulated cluster: it decides the fate of each inter-node call of the in-memory transport.
/// <para>
/// Without a rule, a call passes at once. A rule (<see cref="AddRule"/>) applies a <see cref="CallFault"/> to the
/// next calls that match its sender, target and operation. With <see cref="HoldAll"/> on, every request waits
/// until the harness delivers it, so the harness picks the delivery order. Each action is recorded in
/// <see cref="Journal"/> with the call id: <c>admitted</c>, <c>request held</c>, <c>request released</c>,
/// <c>request lost</c>, <c>request duplicated</c>, <c>request delivered</c> (the request reaches the target),
/// <c>reply held</c>, <c>reply released</c>, <c>reply lost</c>, <c>reply returned</c>,
/// <c>cancelled while held</c>, and <c>abandoned</c> with its cause.
/// </para>
/// <para>
/// The gate also holds the connection of each node incarnation (<see cref="Connect"/>). A call whose caller stops
/// waiting before it ends goes to <see cref="AbandonedCalls"/>.
/// </para>
/// </summary>
internal sealed class SimulatedCallGate(AbandonedCalls abandoned) : IInterNodeCallGate
{
    /// <summary>The transport methods of the commit phase of a transaction: the decision and the commit of its writes.</summary>
    public static readonly string[] CommitOperations = ["DurableOperation", "DurableDecision", "TryCommitMutations", "TryCommitNodeMutations"];

    private readonly Lock gate = new();

    private readonly List<Rule> rules = [];

    private readonly List<CallGateEvent> journal = [];

    private readonly Dictionary<long, CallState> calls = [];

    /// <summary>The connection of each node incarnation, by its <see cref="IKahuna"/>. Guarded by <see cref="gate"/>.</summary>
    private readonly Dictionary<IKahuna, CancellationToken> connections = new(ReferenceEqualityComparer.Instance);

    /// <summary>The calls whose request or reply waits for the harness, in arrival order.</summary>
    private readonly List<Waiting> waiting = [];

    private long nextCallId;

    private long nextSequence;

    private long admitted;

    private long completed;

    /// <summary>When true, every request waits until the harness delivers it.</summary>
    public bool HoldAll { get; set; }

    /// <summary>The number of calls admitted so far.</summary>
    public long Admitted => Interlocked.Read(ref admitted);

    /// <summary>The number of calls whose reply reached the caller or was lost, and of calls that their caller abandoned.</summary>
    public long Completed => Interlocked.Read(ref completed);

    /// <summary>Every action so far, in order.</summary>
    public IReadOnlyList<CallGateEvent> Journal
    {
        get
        {
            lock (gate)
                return journal.ToArray();
        }
    }

    /// <summary>The calls that wait for the harness, in arrival order.</summary>
    public IReadOnlyList<HeldCall> Held
    {
        get
        {
            lock (gate)
            {
                HeldCall[] held = new HeldCall[waiting.Count];

                for (int i = 0; i < waiting.Count; i++)
                {
                    CallState call = waiting[i].Call;
                    held[i] = new HeldCall(call.CallId, call.From, call.To, call.Operation, waiting[i].IsReply);
                }

                return held;
            }
        }
    }

    /// <summary>
    /// Applies <paramref name="fault"/> to the next <paramref name="count"/> calls that match. A null filter
    /// matches every value. The operation is the name of the transport method, such as
    /// <c>TryPrepareNodeMutations</c>.
    /// </summary>
    public void AddRule(CallFault fault, string? from = null, string? to = null, string? operation = null, int count = 1)
    {
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(count);

        lock (gate)
            rules.Add(new Rule(fault, from, to, operation, count));
    }

    /// <summary>Removes every rule. Calls that already wait still wait.</summary>
    public void ClearRules()
    {
        lock (gate)
            rules.Clear();
    }

    /// <summary>Removes the rules of <paramref name="fault"/> whose sender is <paramref name="from"/>.</summary>
    public void RemoveRules(CallFault fault, string from)
    {
        lock (gate)
            rules.RemoveAll(rule => rule.Fault == fault && string.Equals(rule.From, from, StringComparison.Ordinal));
    }

    /// <summary>
    /// Loses every waiting request of <paramref name="from"/>, as the requests of a process that died before it sent
    /// them. Each caller gets the answer of an unreachable node. Answers how many.
    /// </summary>
    public int LoseWaitingRequestsFrom(string from)
    {
        List<Waiting> lost = [];

        lock (gate)
        {
            for (int i = 0; i < waiting.Count; i++)
            {
                Waiting item = waiting[i];

                if (!item.IsReply && string.Equals(item.Call.From, from, StringComparison.Ordinal))
                    lost.Add(item);
            }

            foreach (Waiting item in lost)
            {
                waiting.Remove(item);
                item.Lost = true;
                Record(item.Call, "request lost");
            }
        }

        foreach (Waiting item in lost)
            item.Release.TrySetResult();

        return lost.Count;
    }

    /// <summary>Delivers the request or the reply of the call <paramref name="callId"/>. False when it does not wait.</summary>
    public bool Deliver(long callId)
    {
        Waiting? found = null;

        lock (gate)
        {
            for (int i = 0; i < waiting.Count; i++)
            {
                if (waiting[i].Call.CallId == callId)
                {
                    found = waiting[i];
                    waiting.RemoveAt(i);
                    break;
                }
            }

            if (found is null)
                return false;

            Record(found.Call, found.IsReply ? "reply released" : "request released");
        }

        found.Release.TrySetResult();
        return true;
    }

    /// <summary>Delivers every waiting request and reply, in arrival order, and answers how many.</summary>
    public int DeliverAll()
    {
        Waiting[] released;

        lock (gate)
        {
            if (waiting.Count == 0)
                return 0;

            released = waiting.ToArray();
            waiting.Clear();

            foreach (Waiting item in released)
                Record(item.Call, item.IsReply ? "reply released" : "request released");
        }

        foreach (Waiting item in released)
            item.Release.TrySetResult();

        return released.Length;
    }

    /// <summary>
    /// Records the connection of a node incarnation: <paramref name="connection"/> fires when the incarnation stops. A
    /// call on the incarnation then ends for its caller.
    /// </summary>
    public void Connect(IKahuna node, CancellationToken connection)
    {
        lock (gate)
            connections[node] = connection;
    }

    public CancellationToken ConnectionOf(IKahuna target)
    {
        lock (gate)
            return connections.TryGetValue(target, out CancellationToken connection) ? connection : CancellationToken.None;
    }

    public void Abandon(InterNodeCallTicket ticket, Task call, CancellationToken connection)
    {
        string description;

        lock (gate)
        {
            if (!calls.Remove(ticket.CallId, out CallState? state))
                return;

            Record(state, connection.IsCancellationRequested ? "abandoned: the target stopped" : "abandoned: the caller's token fired");
            Interlocked.Increment(ref completed);
            description = $"call {state.CallId} {state.From} -> {state.To} {state.Operation}";
        }

        abandoned.Add(description, call, connection);
    }

    public async ValueTask<InterNodeCallTicket> AdmitAsync(string from, string to, string operation, CancellationToken cancellationToken)
    {
        CallState call;
        Waiting? hold = null;
        InterNodeCallFate fate = InterNodeCallFate.Deliver;

        lock (gate)
        {
            call = new CallState(++nextCallId, from, to, operation);
            calls[call.CallId] = call;
            Interlocked.Increment(ref admitted);
            Record(call, "admitted");

            CallFault? requestFault = TakeRule(call, static fault => fault is CallFault.HoldRequest or CallFault.LoseRequest or CallFault.Duplicate);
            call.ReplyFault = TakeRule(call, static fault => fault is CallFault.HoldReply or CallFault.LoseReply);

            switch (requestFault)
            {
                case CallFault.LoseRequest:
                    Record(call, "request lost");
                    calls.Remove(call.CallId);
                    Interlocked.Increment(ref completed);
                    return new InterNodeCallTicket(call.CallId, InterNodeCallFate.LoseRequest);

                case CallFault.Duplicate:
                    Record(call, "request duplicated");
                    fate = InterNodeCallFate.Duplicate;
                    break;
            }

            if (requestFault == CallFault.HoldRequest || HoldAll)
            {
                hold = new Waiting(call, IsReply: false);
                waiting.Add(hold);
                Record(call, "request held");
            }
        }

        if (hold is not null)
        {
            try
            {
                await WaitAsync(hold, cancellationToken).ConfigureAwait(false);
            }
            catch (OperationCanceledException)
            {
                // The caller gave up on the held request. The call never reaches its target, and it is complete.
                lock (gate)
                    calls.Remove(call.CallId);

                Interlocked.Increment(ref completed);
                throw;
            }

            if (hold.Lost)
            {
                lock (gate)
                    calls.Remove(call.CallId);

                Interlocked.Increment(ref completed);
                return new InterNodeCallTicket(call.CallId, InterNodeCallFate.LoseRequest);
            }
        }

        lock (gate)
            Record(call, "request delivered");

        return new InterNodeCallTicket(call.CallId, fate);
    }

    public async ValueTask<bool> ReleaseReplyAsync(InterNodeCallTicket ticket, CancellationToken cancellationToken)
    {
        Waiting? hold = null;
        CallState? call;

        lock (gate)
        {
            if (!calls.TryGetValue(ticket.CallId, out call))
                return true;

            switch (call.ReplyFault)
            {
                case CallFault.LoseReply:
                    Record(call, "reply lost");
                    calls.Remove(call.CallId);
                    Interlocked.Increment(ref completed);
                    return false;

                case CallFault.HoldReply:
                    hold = new Waiting(call, IsReply: true);
                    waiting.Add(hold);
                    Record(call, "reply held");
                    break;
            }
        }

        bool cancelled = false;

        try
        {
            if (hold is not null)
                await WaitAsync(hold, cancellationToken).ConfigureAwait(false);

            return true;
        }
        catch (OperationCanceledException)
        {
            // The caller gave up on the held reply: the journal has "cancelled while held", and no reply returns.
            cancelled = true;
            throw;
        }
        finally
        {
            lock (gate)
            {
                if (calls.Remove(call.CallId))
                {
                    if (!cancelled)
                        Record(call, "reply returned");

                    Interlocked.Increment(ref completed);
                }
            }
        }
    }

    private async Task WaitAsync(Waiting hold, CancellationToken cancellationToken)
    {
        try
        {
            await hold.Release.Task.WaitAsync(cancellationToken).ConfigureAwait(false);
        }
        catch (OperationCanceledException)
        {
            lock (gate)
            {
                if (waiting.Remove(hold))
                    Record(hold.Call, "cancelled while held");
            }

            throw;
        }
    }

    /// <summary>Takes one use of the first rule that matches the call and the fault filter. Called under the lock.</summary>
    private CallFault? TakeRule(CallState call, Func<CallFault, bool> kind)
    {
        for (int i = 0; i < rules.Count; i++)
        {
            Rule rule = rules[i];

            if (!kind(rule.Fault) || !rule.Matches(call))
                continue;

            if (--rule.Remaining == 0)
                rules.RemoveAt(i);

            return rule.Fault;
        }

        return null;
    }

    private void Record(CallState call, string action) =>
        journal.Add(new CallGateEvent(call.CallId, ++nextSequence, call.From, call.To, call.Operation, action));

    private sealed class CallState(long callId, string from, string to, string operation)
    {
        public long CallId { get; } = callId;

        public string From { get; } = from;

        public string To { get; } = to;

        public string Operation { get; } = operation;

        public CallFault? ReplyFault { get; set; }
    }

    private sealed record Waiting(CallState Call, bool IsReply)
    {
        public TaskCompletionSource Release { get; } = new(TaskCreationOptions.RunContinuationsAsynchronously);

        /// <summary>Set under the lock before <see cref="Release"/> completes: the request never reaches the target.</summary>
        public bool Lost { get; set; }
    }

    private sealed class Rule(CallFault fault, string? from, string? to, string? operation, int remaining)
    {
        public CallFault Fault { get; } = fault;

        public string? From { get; } = from;

        public int Remaining { get; set; } = remaining;

        public bool Matches(CallState call) =>
            (From is null || string.Equals(From, call.From, StringComparison.Ordinal))
            && (to is null || string.Equals(to, call.To, StringComparison.Ordinal))
            && (operation is null || string.Equals(operation, call.Operation, StringComparison.Ordinal));
    }
}
