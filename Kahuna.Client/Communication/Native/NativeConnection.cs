
/**
 * This file is part of Kahuna
 *
 * For the full copyright and license information, please view the LICENSE.txt
 * file that was distributed with this source code.
 */

using System.Buffers.Binary;
using System.Net.Sockets;
using Kahuna.Shared.Communication.Grpc;
using Kahuna.Shared.Communication.Native;

namespace Kahuna.Client.Communication.Native;

/// <summary>
/// One TCP connection of the native client protocol (see <see cref="NativeProtocol"/>), shared by every
/// caller that sends to the same node.
///
/// <para>A caller encodes its request straight into the connection's send buffer, under a short lock, and
/// returns an awaitable from the slot table. A send loop swaps that buffer for an empty one and writes it to
/// the socket, so every request that was encoded during the previous socket write leaves in the next one.
/// The batch size follows the load, with no timer: an idle connection sends a lone request at once.</para>
///
/// <para>A receive loop parses the answers and completes the slot each one names.</para>
///
/// <para>Limits of this implementation: the send buffer has no upper bound, so a caller is not slowed down
/// when the node stops reading; and the buffers keep the size of the largest burst they carried.</para>
/// </summary>
internal sealed class NativeConnection : IDisposable
{
    private const int InitialBufferBytes = 64 * 1024;

    private const int InitialSlots = 256;

    /// <summary>The slot index is 16 bits of the request id.</summary>
    private const int MaxSlots = 1 << 16;

    private readonly Socket socket;

    private readonly CancellationTokenSource shutdown = new();

    // Guards the slot table, the send buffer and the failure. Never held across an await or a socket call.
    private readonly Lock gate = new();

    // Released once for each change of flushPending from false to true, so its count is at most one.
    private readonly SemaphoreSlim sendSignal = new(0);

    private NativeOperation[] operations;

    private int[] freeSlots;

    private int freeCount;

    private byte[] sendBuffer = new byte[InitialBufferBytes];

    private int sendLength;

    private bool flushPending;

    private Exception? failure;

    private NativeConnection(Socket socket)
    {
        this.socket = socket;

        operations = new NativeOperation[InitialSlots];
        freeSlots = new int[InitialSlots];

        for (int i = 0; i < InitialSlots; i++)
        {
            operations[i] = new(this, i);
            freeSlots[i] = InitialSlots - 1 - i;
        }

        freeCount = InitialSlots;
    }

    /// <summary>Whether the connection ended. A failed connection never recovers; the owner opens another.</summary>
    public bool IsFailed => Volatile.Read(ref failure) is not null;

    public static async Task<NativeConnection> ConnectAsync(string host, int port, CancellationToken cancellationToken)
    {
        Socket socket = new(SocketType.Stream, ProtocolType.Tcp) { NoDelay = true };

        try
        {
            await socket.ConnectAsync(host, port, cancellationToken).ConfigureAwait(false);

            byte[] preface = new byte[NativeProtocol.PrefaceLength];
            NativeProtocol.WritePreface(preface);

            for (int sent = 0; sent < preface.Length;)
                sent += await socket.SendAsync(preface.AsMemory(sent), SocketFlags.None, cancellationToken).ConfigureAwait(false);

            for (int received = 0; received < preface.Length;)
            {
                int read = await socket.ReceiveAsync(preface.AsMemory(received), SocketFlags.None, cancellationToken).ConfigureAwait(false);

                if (read == 0)
                    throw new IOException("The node closed the native connection during the preface");

                received += read;
            }

            if (!NativeProtocol.IsAcceptedPreface(preface))
                throw new IOException("The node answered a native preface this client does not accept");
        }
        catch
        {
            socket.Dispose();
            throw;
        }

        NativeConnection connection = new(socket);

        // Both loops belong to the connection: each ends by failing it, which fails every waiting caller.
        _ = Task.Run(connection.SendLoopAsync, CancellationToken.None);
        _ = Task.Run(connection.ReceiveLoopAsync, CancellationToken.None);

        return connection;
    }

    /// <summary>
    /// Queues one request and returns the awaitable of its answer. The returned task must be awaited exactly
    /// once. Cancellation ends the wait; it does not withdraw a request the node already received.
    /// </summary>
    public ValueTask<NativeAnswer> SendAsync<TRequest>(byte opcode, in TRequest request, CancellationToken cancellationToken)
        where TRequest : struct, INativeMessage
    {
        NativeOperation operation;
        bool wake = false;

        lock (gate)
        {
            if (failure is not null)
                throw new IOException("The native connection is closed", failure);

            operation = Rent();

            try
            {
                int needed = NativeProtocol.HeaderLength + request.GetMaxEncodedLength();

                if (sendBuffer.Length - sendLength < needed)
                    GrowSendBuffer(needed);

                Span<byte> frame = sendBuffer.AsSpan(sendLength);

                int written = request.Encode(frame[NativeProtocol.HeaderLength..]);

                if (written + NativeProtocol.MinFrameLength > NativeProtocol.MaxFrameLength)
                    throw new ArgumentException("The request is larger than a native frame can carry", nameof(request));

                NativeProtocol.WriteHeader(frame, written, opcode, operation.Arm());

                sendLength += NativeProtocol.HeaderLength + written;
            }
            catch
            {
                operation.Disarm();
                freeSlots[freeCount++] = operation.Slot;
                throw;
            }

            if (!flushPending)
            {
                flushPending = true;
                wake = true;
            }
        }

        if (wake)
            sendSignal.Release();

        if (cancellationToken.CanBeCanceled)
            operation.Registration = cancellationToken.UnsafeRegister(
                static (state, token) => ((NativeOperation)state!).TryFail(new OperationCanceledException(token)), operation);

        return operation.Task;
    }

    private NativeOperation Rent()
    {
        if (freeCount == 0)
            GrowSlots();

        return operations[freeSlots[--freeCount]];
    }

    private void GrowSlots()
    {
        int current = operations.Length;

        if (current >= MaxSlots)
            throw new InvalidOperationException($"The native connection already has {MaxSlots} requests in flight");

        int grown = current * 2;

        NativeOperation[] grownOperations = new NativeOperation[grown];
        Array.Copy(operations, grownOperations, current);

        // Every existing slot is in use, so the free list is empty and takes only the new slots.
        int[] grownFree = new int[grown];

        for (int i = current; i < grown; i++)
        {
            grownOperations[i] = new(this, i);
            grownFree[freeCount++] = i;
        }

        freeSlots = grownFree;

        // The receive loop reads this field without the lock; it must see the filled array.
        Volatile.Write(ref operations, grownOperations);
    }

    private void GrowSendBuffer(int needed)
    {
        int size = sendBuffer.Length;

        while (size - sendLength < needed)
            size = checked(size * 2);

        byte[] grown = new byte[size];
        sendBuffer.AsSpan(0, sendLength).CopyTo(grown);
        sendBuffer = grown;
    }

    /// <summary>Puts a slot back in the free list. Called when its caller has read the result.</summary>
    internal void Return(NativeOperation operation)
    {
        lock (gate)
            freeSlots[freeCount++] = operation.Slot;
    }

    private async Task SendLoopAsync()
    {
        // The buffer the callers do not write to. Only this loop touches it between swaps.
        byte[] spare = new byte[InitialBufferBytes];

        try
        {
            while (true)
            {
                await sendSignal.WaitAsync(shutdown.Token).ConfigureAwait(false);

                // Go once through the thread-pool queue before the swap. Callers that are already
                // scheduled, typically the ones the last batch of answers resumed, encode their requests
                // first and leave in the same socket write.
                await Task.Yield();

                byte[] buffer;
                int length;

                lock (gate)
                {
                    buffer = sendBuffer;
                    length = sendLength;

                    sendBuffer = spare;
                    sendLength = 0;
                    flushPending = false;
                }

                for (int sent = 0; sent < length;)
                    sent += await socket.SendAsync(buffer.AsMemory(sent, length - sent), SocketFlags.None, shutdown.Token).ConfigureAwait(false);

                spare = buffer;
            }
        }
        catch (Exception ex)
        {
            Fail(ex);
        }
    }

    private async Task ReceiveLoopAsync()
    {
        byte[] buffer = new byte[InitialBufferBytes];
        int start = 0;
        int end = 0;

        try
        {
            while (true)
            {
                int read = await socket.ReceiveAsync(buffer.AsMemory(end), SocketFlags.None, shutdown.Token).ConfigureAwait(false);

                if (read == 0)
                    throw new IOException("The node closed the native connection");

                end += read;
                start = CompleteFrames(buffer, start, end);

                if (start == end)
                {
                    start = 0;
                    end = 0;
                    continue;
                }

                // What is left is the head of one frame. Move it to the front so the rest has room.
                if (start > 0)
                {
                    buffer.AsSpan(start, end - start).CopyTo(buffer);
                    end -= start;
                    start = 0;
                }

                // A full buffer with no complete frame in it holds a frame larger than the buffer.
                if (end == buffer.Length)
                    Array.Resize(ref buffer, buffer.Length * 2);
            }
        }
        catch (Exception ex)
        {
            Fail(ex);
        }
    }

    /// <summary>Completes every whole frame in <c>buffer[start..end]</c> and returns where the next one starts.</summary>
    private int CompleteFrames(byte[] buffer, int start, int end)
    {
        while (end - start >= NativeProtocol.HeaderLength)
        {
            ReadOnlySpan<byte> frame = buffer.AsSpan(start, end - start);

            int length = BinaryPrimitives.ReadInt32LittleEndian(frame);

            if (length is < NativeProtocol.MinFrameLength or > NativeProtocol.MaxFrameLength)
                throw new IOException("The node sent a native frame with an invalid length");

            if (frame.Length - 4 < length)
                break;

            Complete(frame[4], BinaryPrimitives.ReadUInt32LittleEndian(frame[5..]), frame.Slice(NativeProtocol.HeaderLength, length - NativeProtocol.MinFrameLength));

            start += 4 + length;
        }

        return start;
    }

    private void Complete(byte opcode, uint requestId, ReadOnlySpan<byte> body)
    {
        int slot = (int)(requestId & 0xFFFF);
        ushort generation = (ushort)(requestId >> 16);

        NativeOperation[] table = Volatile.Read(ref operations);

        if (slot >= table.Length)
            throw new IOException("The node answered a native request this connection never sent");

        NativeOperation operation = table[slot];

        // The caller gave up on this request. Skip the decode: nobody reads the answer.
        if (!operation.IsArmedFor(generation))
            return;

        NativeAnswer answer;

        if (opcode == NativeProtocol.OpProtobuf)
            answer = new(default, GrpcBatchClientKeyValueResponse.Parser.ParseFrom(body));
        else if (NativeReply.TryDecode(body, out NativeReply reply))
            answer = new(reply, null);
        else
            throw new IOException("The node sent a native answer that could not be decoded");

        operation.TryComplete(generation, in answer);
    }

    /// <summary>Ends the connection and fails every caller that waits on it. Safe to call more than once.</summary>
    private void Fail(Exception cause)
    {
        NativeOperation[] table;

        lock (gate)
        {
            if (failure is not null)
                return;

            failure = cause;
            table = operations;
        }

        shutdown.Cancel();
        socket.Dispose();

        IOException closed = new("The native connection is closed", cause);

        foreach (NativeOperation operation in table)
            operation.TryFail(closed);
    }

    public void Dispose() => Fail(new ObjectDisposedException(nameof(NativeConnection)));
}
