
/**
 * This file is part of Kahuna
 *
 * For the full copyright and license information, please view the LICENSE.txt
 * file that was distributed with this source code.
 */

using System.Threading.Tasks.Sources;
using Kahuna.Shared.Communication.Grpc;
using Kahuna.Shared.Communication.Native;

namespace Kahuna.Client.Communication.Native;

/// <summary>What a node answered: a binary reply, or the protobuf message of the protobuf opcode.</summary>
internal readonly record struct NativeAnswer(NativeReply Reply, GrpcBatchClientKeyValueResponse? Message);

/// <summary>
/// One slot of a connection's table of requests in flight. The slot is the awaitable a caller waits on, and
/// it is used again for a later request, so a request in flight allocates nothing for its bookkeeping.
///
/// <para>A request id is the slot index in its low 16 bits and the slot's generation in its high 16 bits.
/// The generation changes at every use. An answer is accepted only when its generation is the one the slot
/// is armed with, so an answer to a request that was cancelled cannot complete the request that took the
/// slot afterwards. The generation wraps after 65536 uses of one slot; a production protocol needs a wider
/// request id to rule that out.</para>
///
/// <para>The slot goes back to the connection when the caller reads the result, which an awaiting caller
/// does exactly once.</para>
/// </summary>
internal sealed class NativeOperation : IValueTaskSource<NativeAnswer>
{
    private readonly NativeConnection connection;

    // Continuations run on the thread pool, never on the connection's receive loop.
    private ManualResetValueTaskSourceCore<NativeAnswer> core = new() { RunContinuationsAsynchronously = true };

    // Zero when no caller waits on the slot; otherwise the generation of the request in flight, plus one.
    private int armed;

    private ushort generation;

    public NativeOperation(NativeConnection connection, int slot)
    {
        this.connection = connection;
        Slot = slot;
    }

    public int Slot { get; }

    /// <summary>Set by the sender after the request is queued; disposed when the result is read.</summary>
    public CancellationTokenRegistration Registration { get; set; }

    public ValueTask<NativeAnswer> Task => new(this, core.Version);

    /// <summary>Prepares the slot for a new request and returns its request id. Called under the connection's lock.</summary>
    public uint Arm()
    {
        core.Reset();
        generation++;

        Volatile.Write(ref armed, generation + 1);

        return ((uint)generation << 16) | (uint)Slot;
    }

    /// <summary>Takes the slot out of use without completing it. Called under the connection's lock.</summary>
    public void Disarm() => Volatile.Write(ref armed, 0);

    public bool IsArmedFor(ushort answerGeneration) => Volatile.Read(ref armed) == answerGeneration + 1;

    public bool TryComplete(ushort answerGeneration, in NativeAnswer answer)
    {
        int expected = answerGeneration + 1;

        if (Interlocked.CompareExchange(ref armed, 0, expected) != expected)
            return false;

        core.SetResult(answer);
        return true;
    }

    /// <summary>Fails the request in flight, whichever it is. A slot nobody waits on is left alone.</summary>
    public bool TryFail(Exception exception)
    {
        int current = Volatile.Read(ref armed);

        if (current == 0 || Interlocked.CompareExchange(ref armed, 0, current) != current)
            return false;

        core.SetException(exception);
        return true;
    }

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

            connection.Return(this);
        }
    }

    public ValueTaskSourceStatus GetStatus(short token) => core.GetStatus(token);

    public void OnCompleted(Action<object?> continuation, object? state, short token, ValueTaskSourceOnCompletedFlags flags) =>
        core.OnCompleted(continuation, state, token, flags);
}
