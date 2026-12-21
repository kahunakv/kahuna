/**
 * This file is part of Kahuna
 *
 * For the full copyright and license information, please view the LICENSE.txt
 * file that was distributed with this source code.
 */

using System.Threading.Tasks.Sources;
using Kahuna.Shared.Communication.Native;

namespace Kahuna.Client.Communication.Native;

/// <summary>
/// What a node answered to one request: a binary reply, a protobuf envelope answer, or an error frame. A binary
/// reply can carry the route hint of its resource.
/// </summary>
internal readonly struct NativeAnswer
{
    public NativeAnswer(in NativeReply reply, in NativeRouteHint route, bool hasRoute)
    {
        Reply = reply;
        Route = route;
        HasRoute = hasRoute;
    }

    public NativeAnswer(object message)
    {
        Message = message;
    }

    public NativeAnswer(NativeErrorCode errorCode, string errorText)
    {
        IsError = true;
        ErrorCode = errorCode;
        ErrorText = errorText;
    }

    public NativeReply Reply { get; }

    /// <summary>The parsed answer of an envelope opcode; null for every other answer.</summary>
    public object? Message { get; }

    public NativeRouteHint Route { get; }

    public bool HasRoute { get; }

    /// <summary>Whether the node answered the request with an error frame. The code alone does not tell it.</summary>
    public bool IsError { get; }

    /// <summary>The code of the error frame; meaningful only when <see cref="IsError"/> is true.</summary>
    public NativeErrorCode ErrorCode { get; }

    public string? ErrorText { get; }
}

/// <summary>
/// One slot of a connection's table of requests in flight. The slot is the awaitable a caller waits on, and it is
/// used again for a later request, so a request in flight allocates nothing for its bookkeeping.
///
/// <para>A request id is the slot index in its low 16 bits and the slot's generation in its high 16 bits. The
/// generation runs from 1 to 65535, so no request id is 0, which the protocol keeps for the connection.</para>
///
/// <para>A slot goes back to the pool only when both its caller has read the result and the node has answered.
/// A caller that leaves early (cancel, deadline) therefore keeps its slot out of the pool until the late answer
/// arrives or the connection closes, so a late answer can never complete a later request, whatever the width of
/// the generation. The generation check stays as a consistency check: a mismatch is a protocol error.</para>
/// </summary>
internal sealed class NativeOperation : IValueTaskSource<NativeAnswer>
{
    /// <summary>The node owes an answer for the request in the slot.</summary>
    private const int Owed = 1;

    /// <summary>The caller has not read the result yet.</summary>
    private const int Waiting = 2;

    /// <summary>The result is set; no later completion can change it.</summary>
    private const int Done = 4;

    private readonly NativeConnection connection;

    // Continuations run on the thread pool, never on the connection's receive loop.
    private ManualResetValueTaskSourceCore<NativeAnswer> core = new() { RunContinuationsAsynchronously = true };

    private int state;

    private int generation;

    public NativeOperation(NativeConnection connection, int slot)
    {
        this.connection = connection;
        Slot = slot;
    }

    public int Slot { get; }

    /// <summary>The opcode of the request in the slot. An answer must repeat it.</summary>
    public byte Opcode { get; private set; }

    /// <summary>When the caller stops its wait, in <see cref="Environment.TickCount64"/> units; 0 for no deadline.</summary>
    public long DeadlineTicks { get; private set; }

    /// <summary>Set by the sender after the request is queued; disposed when the result is read.</summary>
    public CancellationTokenRegistration Registration { get; set; }

    public ValueTask<NativeAnswer> Task => new(this, core.Version);

    /// <summary>Whether a caller waits on the slot and no result is set yet.</summary>
    public bool IsPending
    {
        get
        {
            int current = Volatile.Read(ref state);
            return (current & Waiting) != 0 && (current & Done) == 0;
        }
    }

    /// <summary>
    /// Prepares the slot for a new request and returns its request id. Called under the connection's lock, on a slot
    /// that is new or that <see cref="Recycle"/> cleared.
    /// </summary>
    public uint Arm(byte opcode, long deadlineTicks)
    {
        int next = generation == ushort.MaxValue ? 1 : generation + 1;
        Volatile.Write(ref generation, next);

        Opcode = opcode;
        DeadlineTicks = deadlineTicks;

        Volatile.Write(ref state, Owed | Waiting);

        return ((uint)next << 16) | (uint)Slot;
    }

    /// <summary>Takes the slot out of use when its frame was never queued. Called under the connection's lock.</summary>
    public void Disarm() => Volatile.Write(ref state, 0);

    /// <summary>
    /// Drops the result of the last request, so a free slot does not keep its answer alive. Called once the caller read
    /// the result and the answer arrived, before the slot goes back to the free list. The caller disposed its
    /// cancellation registration first, so no callback can touch the slot.
    /// </summary>
    public void Recycle() => core.Reset();

    /// <summary>Checks an answer against the slot, before its body is decoded.</summary>
    public NativeAnswerMatch Match(ushort answerGeneration, byte opcode)
    {
        if (Volatile.Read(ref generation) != answerGeneration)
            return NativeAnswerMatch.Mismatch;

        int current = Volatile.Read(ref state);

        if ((current & Owed) == 0)
            return NativeAnswerMatch.NotOwed;

        if (opcode != Opcode && opcode != NativeProtocol.OpError)
            return NativeAnswerMatch.Mismatch;

        return (current & Done) == 0 ? NativeAnswerMatch.Awaited : NativeAnswerMatch.Abandoned;
    }

    /// <summary>
    /// Records the answer of the request in the slot. The caller checked it with <see cref="Match"/>. Only the receive
    /// loop calls this, so the answer is recorded once.
    /// </summary>
    public void Complete(in NativeAnswer answer)
    {
        bool publish = TrySetDone();

        // The answer is no longer owed before the caller can see the result. A caller that reads the result therefore
        // finds the slot settled and frees it, and is never counted as a caller that left early.
        int before = Interlocked.And(ref state, ~Owed);

        if (publish)
        {
            // No other path completes or frees the slot before this result is set: the caller waits for it, and a
            // cancellation or a connection failure cannot set Done again.
            core.SetResult(answer);
            return;
        }

        // The caller already read its cancellation or deadline: this was a late answer, and the slot is free now.
        if ((before & Waiting) == 0)
        {
            connection.OnLateAnswer();
            connection.Return(this);
        }
    }

    /// <summary>Ends the caller's wait with an exception. The slot stays out of the pool until the node answers.</summary>
    public bool TryFail(Exception exception)
    {
        if ((Volatile.Read(ref state) & Waiting) == 0)
            return false;

        if (!TrySetDone())
            return false;

        core.SetException(exception);
        return true;
    }

    private bool TrySetDone() => (Interlocked.Or(ref state, Done) & Done) == 0;

    public NativeAnswer GetResult(short token)
    {
        try
        {
            return core.GetResult(token);
        }
        finally
        {
            // Dispose waits for a running cancellation callback, so none can touch the slot after this.
            Registration.Dispose();
            Registration = default;

            int before = Interlocked.And(ref state, ~Waiting);

            if ((before & Owed) == 0)
                connection.Return(this);
            else
                connection.OnSlotLeft();
        }
    }

    public ValueTaskSourceStatus GetStatus(short token) => core.GetStatus(token);

    public void OnCompleted(Action<object?> continuation, object? state, short token, ValueTaskSourceOnCompletedFlags flags) =>
        core.OnCompleted(continuation, state, token, flags);
}

/// <summary>How an answer relates to the slot its request id names.</summary>
internal enum NativeAnswerMatch
{
    /// <summary>A caller waits for this answer.</summary>
    Awaited,

    /// <summary>The caller left; the answer frees the slot and is not decoded.</summary>
    Abandoned,

    /// <summary>The slot has no request in flight. A protocol error.</summary>
    NotOwed,

    /// <summary>Another generation or another opcode. A protocol error.</summary>
    Mismatch
}
