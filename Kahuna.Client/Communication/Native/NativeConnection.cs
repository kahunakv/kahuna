/**
 * This file is part of Kahuna
 *
 * For the full copyright and license information, please view the LICENSE.txt
 * file that was distributed with this source code.
 */

using System.Buffers.Binary;
using System.Net.Security;
using System.Net.Sockets;
using Google.Protobuf;
using Kahuna.Shared.Communication.Grpc;
using Kahuna.Shared.Communication.Native;

namespace Kahuna.Client.Communication.Native;

/// <summary>
/// One connection of the native client protocol (see <see cref="NativeProtocol"/>), shared by every caller that
/// sends to the same node.
///
/// <para>A caller encodes its request straight into the connection's send buffer, under a short lock, and returns
/// an awaitable from the slot table. A send loop yields once to the thread pool, swaps that buffer for an empty one
/// and writes it to the socket, so every request that was encoded during the previous socket write leaves in the
/// next one. The batch size follows the load, with no timer: an idle connection sends a lone request at once.</para>
///
/// <para>A receive loop parses the answers and completes the slot each one names. Flow control: the requests in
/// flight have a bound, the smaller of the client setting and the node's Settings frame, and the send buffer has a
/// byte bound. A caller above either bound waits without a blocked thread.</para>
///
/// <para>A connection that receives GoAway, or that holds too many slots that wait for a late answer, takes no new
/// requests and closes when its requests in flight reach zero.</para>
///
/// <para>A caller whose token is already cancelled, or whose deadline passed, sends nothing: the connection checks
/// both under its lock, before the frame goes into the send buffer. After that point the request can reach the node,
/// and a cancellation only ends the wait.</para>
/// </summary>
internal sealed class NativeConnection : IDisposable
{
    private const int InitialBufferBytes = 64 * 1024;

    /// <summary>A buffer above this size is dropped after use, so one large burst does not hold memory for good.</summary>
    private const int RetainedBufferBytes = 1024 * 1024;

    private const int InitialSlots = 64;

    /// <summary>The slot index is 16 bits of the request id.</summary>
    private const int MaxSlots = 1 << 16;

    /// <summary>The longest Settings body the client reads during the handshake.</summary>
    private const int MaxSettingsBody = 4096;

    /// <summary>
    /// Bytes of control frames the connection queues between two socket writes. A node that keeps sending Pings while
    /// the connection cannot write fails the connection at this bound.
    /// </summary>
    private const int ControlAllowanceBytes = 4 * 1024;

    private readonly Socket socket;

    private readonly Stream stream;

    private readonly NativeConnectionSettings settings;

    private readonly int maxRequestsInFlight;

    private readonly int maxFrameLength;

    // Guards the slot table, the send buffer, the admission count and queue, and the connection state. Never held
    // across an await or a socket call.
    private readonly Lock gate = new();

    // Released once for each change of flushPending from false to true, and once when the connection fails.
    private readonly SemaphoreSlim sendSignal = new(0);

    // Callers that wait for an admission, oldest first. A caller whose wait ends takes its entry out, so the list holds
    // only callers that still wait.
    private readonly LinkedList<TaskCompletionSource<bool>> admissionWaiters = new();

    private readonly Action<NativeGoAwayReason>? goAwayReceived;

    private readonly PeriodicTimer timer;

    private NativeOperation[] operations;

    private int[] freeSlots;

    private int freeCount;

    private byte[] sendBuffer = new byte[InitialBufferBytes];

    private int sendLength;

    private int sendFrames;

    // Bytes of control frames queued since the last swap.
    private int controlBytes;

    private long requestsSent;

    private bool flushPending;

    // Completed by the send loop at its next swap. A caller that finds the send buffer full waits on it.
    private TaskCompletionSource? room;

    // Requests admitted and not yet answered and read, the ones that wait for a late answer included.
    private int admitted;

    private int lateSlots;

    private int draining;

    private long drainStartTicks;

    private Exception? failure;

    // When the receive loop last completed a whole frame. A partial frame proves nothing about the node.
    private long lastFrameTicks;

    // When the outstanding Ping left, or 0. Only the maintenance loop reads and writes it.
    private long pingSentTicks;

    private ulong pingToken;

    // The token of the last Ping the client sent, or 0. Written by the maintenance loop, read by the receive loop.
    private ulong outstandingPing;

    // The token of the last Pong the node sent. Written by the receive loop.
    private ulong answeredPing;

    // The reason of the GoAway the node sent, or 0.
    private int goAwayReason;

    private NativeConnection(Socket socket, Stream stream, NativeConnectionSettings settings, NativeSettings nodeSettings, Action<NativeGoAwayReason>? goAwayReceived)
    {
        this.socket = socket;
        this.stream = stream;
        this.settings = settings;
        this.goAwayReceived = goAwayReceived;

        maxRequestsInFlight = Math.Min(Math.Min(settings.MaxRequestsInFlight, nodeSettings.MaxRequestsInFlight), MaxSlots - 1);
        maxFrameLength = nodeSettings.MaxFrameLength;

        int initial = Math.Min(InitialSlots, MaxSlots);
        operations = new NativeOperation[initial];
        freeSlots = new int[initial];

        for (int i = 0; i < initial; i++)
        {
            operations[i] = new(this, i);
            freeSlots[i] = initial - 1 - i;
        }

        freeCount = initial;
        lastFrameTicks = Environment.TickCount64;
        timer = new(MaintenancePeriod(settings));
    }

    /// <summary>Whether the connection takes new requests.</summary>
    public bool IsUsable => Volatile.Read(ref failure) is null && Volatile.Read(ref draining) == 0;

    /// <summary>Whether the connection ended. A closed connection never opens again; the owner opens another.</summary>
    public bool IsClosed => Volatile.Read(ref failure) is not null;

    /// <summary>The bound on requests in flight, after the node's Settings frame.</summary>
    public int MaxRequestsInFlight => maxRequestsInFlight;

    /// <summary>The largest frame the node accepts, from its Settings frame.</summary>
    public int MaxFrameLength => maxFrameLength;

    /// <summary>Requests admitted and not yet answered and read.</summary>
    public int RequestsInFlight
    {
        get
        {
            lock (gate)
                return admitted;
        }
    }

    /// <summary>Slots whose caller left before the answer arrived.</summary>
    public int LateAnswerSlots
    {
        get
        {
            lock (gate)
                return lateSlots;
        }
    }

    /// <summary>Callers that wait for an admission.</summary>
    public int WaitingForAdmission
    {
        get
        {
            lock (gate)
                return admissionWaiters.Count;
        }
    }

    /// <summary>Requests the connection put in its send buffer since it opened.</summary>
    public long RequestsSent
    {
        get
        {
            lock (gate)
                return requestsSent;
        }
    }

    /// <summary>The reason of the GoAway the node sent; null when it sent none.</summary>
    public NativeGoAwayReason? GoAwayReason
    {
        get
        {
            int reason = Volatile.Read(ref goAwayReason);
            return reason == 0 ? null : (NativeGoAwayReason)reason;
        }
    }

    /// <summary>
    /// Opens a connection: TCP, TLS when the address asks for it, the preface exchange and the node's Settings frame.
    /// <paramref name="goAwayReceived"/> runs on the receive loop when the node sends GoAway, after the connection
    /// stopped taking new requests.
    /// </summary>
    public static async Task<NativeConnection> ConnectAsync(NativeEndpointAddress address, NativeConnectionSettings settings, CancellationToken cancellationToken, Action<NativeGoAwayReason>? goAwayReceived = null)
    {
        Socket socket = new(SocketType.Stream, ProtocolType.Tcp) { NoDelay = true };
        Stream? stream = null;

        using CancellationTokenSource timeout = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken);
        timeout.CancelAfter(settings.ConnectTimeout);

        try
        {
            await socket.ConnectAsync(address.Host, address.Port, timeout.Token).ConfigureAwait(false);

            stream = new NetworkStream(socket, ownsSocket: true);

            if (address.Tls)
            {
                SslStream ssl = new(stream, leaveInnerStreamOpen: false);
                stream = ssl;

                await ssl.AuthenticateAsClientAsync(new SslClientAuthenticationOptions
                {
                    TargetHost = address.Host,
                    RemoteCertificateValidationCallback = settings.CertificateValidation
                }, timeout.Token).ConfigureAwait(false);
            }

            byte[] buffer = new byte[NativeProtocol.HeaderLength + NativeSettings.EncodedLength];

            NativeProtocol.WritePreface(buffer);
            await stream.WriteAsync(buffer.AsMemory(0, NativeProtocol.PrefaceLength), timeout.Token).ConfigureAwait(false);

            await stream.ReadExactlyAsync(buffer.AsMemory(0, NativeProtocol.PrefaceLength), timeout.Token).ConfigureAwait(false);

            if (!NativeProtocol.TryReadPreface(buffer, out byte version))
                throw new NativeConnectionException("The node did not answer with a native preface");

            if (version != NativeProtocol.Version)
                throw new NativeConnectionException($"The node accepts native protocol version {version}; this client speaks version {NativeProtocol.Version}");

            await stream.ReadExactlyAsync(buffer.AsMemory(0, NativeProtocol.HeaderLength), timeout.Token).ConfigureAwait(false);

            NativeProtocol.ReadHeader(buffer, out int length, out byte opcode, out byte flags, out uint requestId);

            int bodyLength = length - NativeProtocol.MinFrameLength;

            if (opcode != NativeProtocol.OpSettings || flags != 0 || requestId != 0 || bodyLength is < 0 or > MaxSettingsBody)
                throw new NativeConnectionException("The node did not send a valid Settings frame after its preface");

            byte[] body = bodyLength <= buffer.Length ? buffer : new byte[bodyLength];
            await stream.ReadExactlyAsync(body.AsMemory(0, bodyLength), timeout.Token).ConfigureAwait(false);

            if (NativeSettings.TryDecode(body.AsSpan(0, bodyLength), out NativeSettings nodeSettings) != NativeDecodeResult.Ok)
                throw new NativeConnectionException("The node sent a Settings frame this client cannot read");

            NativeConnection connection = new(socket, stream, settings, nodeSettings, goAwayReceived);
            connection.Start();

            return connection;
        }
        catch (OperationCanceledException ex) when (!cancellationToken.IsCancellationRequested)
        {
            Close(stream, socket);
            throw new NativeConnectionException($"The native connection to {address} did not open within {settings.ConnectTimeout}", ex);
        }
        catch
        {
            Close(stream, socket);
            throw;
        }
    }

    private static void Close(Stream? stream, Socket socket)
    {
        stream?.Dispose();
        socket.Dispose();
    }

    private void Start()
    {
        NativeClientMetrics.Connections.Add(1);

        // The loops belong to the connection: each ends by failing it, which fails every waiting caller.
        _ = Task.Run(SendLoopAsync, CancellationToken.None);
        _ = Task.Run(ReceiveLoopAsync, CancellationToken.None);
        _ = Task.Run(MaintainAsync, CancellationToken.None);
    }

    private static TimeSpan MaintenancePeriod(NativeConnectionSettings settings)
    {
        TimeSpan period = TimeSpan.FromSeconds(1);

        if (settings.KeepAliveInterval > TimeSpan.Zero && settings.KeepAliveInterval / 4 < period)
            period = settings.KeepAliveInterval / 4;

        if (settings.OperationTimeout > TimeSpan.Zero && settings.OperationTimeout / 8 < period)
            period = settings.OperationTimeout / 8;

        return period < TimeSpan.FromMilliseconds(20) ? TimeSpan.FromMilliseconds(20) : period;
    }

    /// <summary>
    /// Queues one request and returns the awaitable of its answer. A caller with no token of its own gets the default
    /// operation timeout of the client, counted from this call.
    /// </summary>
    public ValueTask<NativeAnswer> SendAsync<TRequest>(byte opcode, in TRequest request, CancellationToken cancellationToken)
        where TRequest : struct, INativeMessage =>
        SendAsync(opcode, in request, NativeDeadline.For(settings.OperationTimeout, cancellationToken), cancellationToken);

    /// <summary>
    /// Queues one request and returns the awaitable of its answer. The returned task must be awaited exactly once.
    /// Cancellation ends the wait; it does not withdraw a request the node already received. A request whose token is
    /// cancelled, or whose deadline passed, before its frame is queued is not sent.
    ///
    /// <para><paramref name="deadlineTicks"/> is the time, in <see cref="Environment.TickCount64"/> units, at which
    /// the wait ends with the default operation timeout, or 0 for none. It covers the wait for an admission, for
    /// room in the send buffer and for the answer.</para>
    ///
    /// <para>Throws <see cref="NativeRefusedException"/> when the connection takes no new requests: the request was not
    /// sent, and the caller can send it on another connection. Throws <see cref="NativeRequestTooLargeException"/>
    /// when the request does not fit in a frame the node accepts.</para>
    /// </summary>
    public ValueTask<NativeAnswer> SendAsync<TRequest>(byte opcode, in TRequest request, long deadlineTicks, CancellationToken cancellationToken)
        where TRequest : struct, INativeMessage
    {
        CheckFrameSize(in request);

        NativeOperation? operation = null;
        LinkedListNode<TaskCompletionSource<bool>>? waiter = null;
        Task? full = null;
        bool wake = false;

        // One pass under the lock takes the admission and queues the frame.
        lock (gate)
        {
            if (failure is not null || draining != 0)
                throw new NativeRefusedException("The native connection takes no new requests");

            if (admitted < maxRequestsInFlight)
            {
                admitted++;

                try
                {
                    operation = QueueLocked(opcode, in request, deadlineTicks, cancellationToken, out wake, out full);
                }
                catch
                {
                    // No caller waits for an admission while one is free, so it goes straight back to the pool.
                    admitted--;
                    throw;
                }
            }
            else
            {
                ThrowIfEnded(deadlineTicks, cancellationToken);

                waiter = admissionWaiters.AddLast(new TaskCompletionSource<bool>(TaskCreationOptions.RunContinuationsAsynchronously));
            }
        }

        if (operation is not null)
            return Queued(operation, wake, cancellationToken);

        if (waiter is not null)
            return SendSlowAsync(opcode, request, waiter, deadlineTicks, cancellationToken);

        // The admission passes to the slow path, which waits for room in the send buffer.
        return SendAdmittedAsync(opcode, request, full, deadlineTicks, cancellationToken);
    }

    /// <summary>
    /// Refuses a request that cannot fit in a frame the node accepts, before any work under the lock. The exact size is
    /// computed only when the cheap upper bound is above the limit.
    /// </summary>
    private void CheckFrameSize<TRequest>(in TRequest request) where TRequest : struct, INativeMessage
    {
        int limit = maxFrameLength - NativeProtocol.MinFrameLength;

        if (request.GetMaxEncodedLength() <= limit)
            return;

        int exact = request.GetEncodedLength();

        if (exact > limit)
            throw new NativeRequestTooLargeException($"The request takes {exact} bytes; the node accepts frames of at most {maxFrameLength} bytes");
    }

    private static void ThrowIfEnded(long deadlineTicks, CancellationToken cancellationToken)
    {
        cancellationToken.ThrowIfCancellationRequested();

        if (NativeDeadline.HasPassed(deadlineTicks))
            throw NativeDeadline.Exceeded();
    }

    private async ValueTask<NativeAnswer> SendSlowAsync<TRequest>(byte opcode, TRequest request, LinkedListNode<TaskCompletionSource<bool>> waiter, long deadlineTicks, CancellationToken cancellationToken)
        where TRequest : struct, INativeMessage
    {
        try
        {
            await NativeDeadline.WaitAsync(waiter.Value.Task, deadlineTicks, cancellationToken).ConfigureAwait(false);
        }
        catch (OperationCanceledException)
        {
            // The admission can be granted while the wait ends: give it back.
            if (!WithdrawWaiter(waiter) && waiter.Value.Task.IsCompletedSuccessfully)
                ReleaseAdmission();

            throw;
        }

        return await SendAdmittedAsync(opcode, request, null, deadlineTicks, cancellationToken).ConfigureAwait(false);
    }

    /// <summary>
    /// Takes a waiter whose wait ended out of the list. False when it already left the list: an admission was granted
    /// to it, or the connection refused it.
    /// </summary>
    private bool WithdrawWaiter(LinkedListNode<TaskCompletionSource<bool>> waiter)
    {
        lock (gate)
        {
            if (waiter.List is null)
                return false;

            admissionWaiters.Remove(waiter);
            return true;
        }
    }

    /// <summary>Queues a request that holds an admission, after it waits for room in the send buffer.</summary>
    private async ValueTask<NativeAnswer> SendAdmittedAsync<TRequest>(byte opcode, TRequest request, Task? full, long deadlineTicks, CancellationToken cancellationToken)
        where TRequest : struct, INativeMessage
    {
        ValueTask<NativeAnswer> answer;
        bool queued = false;

        try
        {
            while (true)
            {
                if (full is not null)
                    await NativeDeadline.WaitAsync(full, deadlineTicks, cancellationToken).ConfigureAwait(false);

                if (TryQueue(opcode, in request, deadlineTicks, cancellationToken, out answer, out full))
                {
                    queued = true;
                    break;
                }
            }
        }
        finally
        {
            if (!queued)
                ReleaseAdmission();
        }

        return await answer.ConfigureAwait(false);
    }

    /// <summary>
    /// Gives an admission to the next waiter that still waits, or back to the pool. A connection that takes no new
    /// requests closes when its last admission comes back.
    /// </summary>
    private void ReleaseAdmission()
    {
        bool close;

        lock (gate)
            close = ReleaseAdmissionLocked();

        if (close)
            Fail(new NativeConnectionException("The native connection drained"));
    }

    /// <summary>
    /// Called under the lock. Returns true when a connection that takes no new requests got its last admission back,
    /// so the caller closes it after it leaves the lock.
    /// </summary>
    private bool ReleaseAdmissionLocked()
    {
        while (admissionWaiters.First is { } waiter)
        {
            admissionWaiters.RemoveFirst();

            // The continuation of the waiter runs asynchronously, so completing it under the lock runs no caller code.
            if (waiter.Value.TrySetResult(true))
                return false;
        }

        admitted--;
        return draining != 0 && failure is null && admitted == 0;
    }

    /// <summary>Queues a request that already holds an admission. False when the send buffer has no room for it.</summary>
    private bool TryQueue<TRequest>(byte opcode, in TRequest request, long deadlineTicks, CancellationToken cancellationToken, out ValueTask<NativeAnswer> answer, out Task? full)
        where TRequest : struct, INativeMessage
    {
        NativeOperation? operation;
        bool wake;

        lock (gate)
        {
            if (failure is not null || draining != 0)
                throw new NativeRefusedException("The native connection takes no new requests");

            operation = QueueLocked(opcode, in request, deadlineTicks, cancellationToken, out wake, out full);
        }

        if (operation is null)
        {
            answer = default;
            return false;
        }

        answer = Queued(operation, wake, cancellationToken);
        return true;
    }

    /// <summary>
    /// Called under the lock. Encodes the frame into the send buffer and returns the slot that waits for its answer, or
    /// null with the task to wait on when the buffer has no room. Throws, with nothing queued, when the token is
    /// cancelled, the deadline passed or the request does not fit in a frame.
    /// </summary>
    private NativeOperation? QueueLocked<TRequest>(byte opcode, in TRequest request, long deadlineTicks, CancellationToken cancellationToken, out bool wake, out Task? full)
        where TRequest : struct, INativeMessage
    {
        wake = false;
        full = null;

        // The last point at which the request can still be withdrawn. The frame leaves with the next socket write.
        ThrowIfEnded(deadlineTicks, cancellationToken);

        int needed = NativeProtocol.HeaderLength + request.GetMaxEncodedLength();

        // A request that is alone in the buffer always goes, so one larger than the bound is not stuck.
        if (sendLength > 0 && sendLength + needed > settings.SendBufferBytes)
        {
            room ??= new(TaskCreationOptions.RunContinuationsAsynchronously);
            full = room.Task;
            return null;
        }

        if (sendBuffer.Length - sendLength < needed)
            GrowSendBuffer(needed);

        NativeOperation operation = Rent();

        Span<byte> frame = sendBuffer.AsSpan(sendLength);
        int written;

        try
        {
            written = request.Encode(frame[NativeProtocol.HeaderLength..]);
        }
        catch
        {
            Unrent(operation);
            throw;
        }

        if (written > maxFrameLength - NativeProtocol.MinFrameLength)
        {
            Unrent(operation);
            throw new NativeRequestTooLargeException($"The request takes {written} bytes; the node accepts frames of at most {maxFrameLength} bytes");
        }

        uint requestId = operation.Arm(opcode, deadlineTicks);

        NativeProtocol.WriteHeader(frame, written, opcode, 0, requestId);

        sendLength += NativeProtocol.HeaderLength + written;
        sendFrames++;
        requestsSent++;

        if (!flushPending)
        {
            flushPending = true;
            wake = true;
        }

        return operation;
    }

    /// <summary>The part of queueing that runs after the lock: the metric, the send loop wake and the cancellation.</summary>
    private ValueTask<NativeAnswer> Queued(NativeOperation operation, bool wake, CancellationToken cancellationToken)
    {
        NativeClientMetrics.RequestsInFlight.Add(1);

        if (wake)
            sendSignal.Release();

        if (cancellationToken.CanBeCanceled)
            operation.Registration = cancellationToken.UnsafeRegister(
                static (state, token) => ((NativeOperation)state!).TryFail(new OperationCanceledException(token)), operation);

        return operation.Task;
    }

    /// <summary>
    /// Queues a control frame with request id 0. Control frames take no admission and no slot, and they have a small
    /// byte allowance of their own between two socket writes. A frame above it fails the connection.
    /// </summary>
    private void QueueControl<TMessage>(byte opcode, in TMessage message) where TMessage : struct, INativeMessage
    {
        bool wake = false;

        lock (gate)
        {
            if (failure is not null)
                return;

            int needed = NativeProtocol.HeaderLength + message.GetMaxEncodedLength();

            if (controlBytes + needed > ControlAllowanceBytes)
                throw Violation("control_backlog", "The node sends control frames faster than the connection can write them");

            controlBytes += needed;

            if (sendBuffer.Length - sendLength < needed)
                GrowSendBuffer(needed);

            Span<byte> frame = sendBuffer.AsSpan(sendLength);
            int written = message.Encode(frame[NativeProtocol.HeaderLength..]);

            NativeProtocol.WriteHeader(frame, written, opcode, 0, 0);

            sendLength += NativeProtocol.HeaderLength + written;
            sendFrames++;

            if (!flushPending)
            {
                flushPending = true;
                wake = true;
            }
        }

        if (wake)
            sendSignal.Release();
    }

    private NativeOperation Rent()
    {
        if (freeCount == 0)
            GrowSlots();

        return operations[freeSlots[--freeCount]];
    }

    /// <summary>Puts back a slot whose frame was never queued. Called under the lock.</summary>
    private void Unrent(NativeOperation operation)
    {
        operation.Disarm();
        freeSlots[freeCount++] = operation.Slot;
    }

    private void GrowSlots()
    {
        int current = operations.Length;

        if (current >= MaxSlots)
            throw new InvalidOperationException($"The native connection already has {MaxSlots} requests in flight");

        int grown = Math.Min(current * 2, MaxSlots);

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

    /// <summary>Puts a slot back in the free list. Called when its caller has read the result and its answer arrived.</summary>
    internal void Return(NativeOperation operation)
    {
        bool close;

        operation.Recycle();

        // One pass under the lock frees the slot and releases the admission.
        lock (gate)
        {
            // The metrics of a closed connection were settled when it closed.
            if (failure is not null)
                return;

            freeSlots[freeCount++] = operation.Slot;
            close = ReleaseAdmissionLocked();
        }

        NativeClientMetrics.RequestsInFlight.Add(-1);

        if (close)
            Fail(new NativeConnectionException("The native connection drained"));
    }

    /// <summary>
    /// A caller read its result before the answer arrived. The slot waits for the late answer. The connection drains
    /// when the late slots pass the limit, or when they hold every admission, because then no new request can run.
    /// </summary>
    internal void OnSlotLeft()
    {
        bool drain;

        lock (gate)
        {
            if (failure is not null)
                return;

            lateSlots++;
            drain = lateSlots > settings.LateAnswerSlotLimit || lateSlots >= maxRequestsInFlight;
        }

        NativeClientMetrics.LateAnswerSlots.Add(1);

        if (drain)
            StartDrain();
    }

    /// <summary>The late answer of a slot whose caller left arrived.</summary>
    internal void OnLateAnswer()
    {
        lock (gate)
        {
            if (failure is not null)
                return;

            lateSlots--;
        }

        NativeClientMetrics.LateAnswerSlots.Add(-1);
    }

    /// <summary>
    /// Stops new requests. The requests in flight keep their slots, and the connection closes when the last one ends
    /// or when the drain time passes.
    /// </summary>
    public void StartDrain()
    {
        bool close;
        List<TaskCompletionSource<bool>>? refused;

        lock (gate)
        {
            if (draining != 0 || failure is not null)
                return;

            Volatile.Write(ref draining, 1);
            drainStartTicks = Environment.TickCount64;

            refused = TakeWaitersLocked();
            close = admitted == 0;
        }

        if (refused is not null)
        {
            NativeRefusedException error = new("The native connection takes no new requests");

            foreach (TaskCompletionSource<bool> waiter in refused)
                waiter.TrySetException(error);
        }

        if (close)
            Fail(new NativeConnectionException("The native connection drained"));
    }

    /// <summary>Empties the list of admission waiters. Called under the lock.</summary>
    private List<TaskCompletionSource<bool>>? TakeWaitersLocked()
    {
        if (admissionWaiters.Count == 0)
            return null;

        List<TaskCompletionSource<bool>> waiters = new(admissionWaiters.Count);

        foreach (TaskCompletionSource<bool> waiter in admissionWaiters)
            waiters.Add(waiter);

        admissionWaiters.Clear();
        return waiters;
    }

    private async Task SendLoopAsync()
    {
        // The buffer the callers do not write to. Only this loop touches it between swaps.
        byte[] spare = new byte[InitialBufferBytes];

        try
        {
            while (true)
            {
                await sendSignal.WaitAsync().ConfigureAwait(false);

                if (Volatile.Read(ref failure) is not null)
                    return;

                // Go once through the thread-pool queue before the swap. Callers that are already scheduled,
                // typically the ones the last batch of answers resumed, encode their requests first and leave in
                // the same socket write.
                await Task.Yield();

                byte[] buffer;
                int length;
                int frames;
                TaskCompletionSource? waiting;

                lock (gate)
                {
                    if (failure is not null)
                        return;

                    buffer = sendBuffer;
                    length = sendLength;
                    frames = sendFrames;

                    sendBuffer = spare;
                    sendLength = 0;
                    sendFrames = 0;
                    controlBytes = 0;
                    flushPending = false;

                    waiting = room;
                    room = null;
                }

                waiting?.TrySetResult();

                if (length > 0)
                {
                    await stream.WriteAsync(buffer.AsMemory(0, length)).ConfigureAwait(false);

                    NativeClientMetrics.FramesSent.Add(frames);
                    NativeClientMetrics.BytesSent.Add(length);
                    NativeClientMetrics.FramesPerWrite.Record(frames);
                }

                spare = buffer.Length > RetainedBufferBytes ? new byte[InitialBufferBytes] : buffer;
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
                int read = await stream.ReadAsync(buffer.AsMemory(end)).ConfigureAwait(false);

                if (read == 0)
                    throw new NativeConnectionException("The node closed the native connection");

                NativeClientMetrics.BytesReceived.Add(read);

                end += read;

                int frames = CompleteFrames(buffer, ref start, end);

                if (frames > 0)
                {
                    Volatile.Write(ref lastFrameTicks, Environment.TickCount64);
                    NativeClientMetrics.FramesReceived.Add(frames);
                }

                if (start == end)
                {
                    start = 0;
                    end = 0;

                    if (buffer.Length > RetainedBufferBytes)
                        buffer = new byte[InitialBufferBytes];

                    continue;
                }

                // What is left is the head of one frame. Move it to the front so the rest has room.
                if (start > 0)
                {
                    buffer.AsSpan(start, end - start).CopyTo(buffer);
                    end -= start;
                    start = 0;
                }

                // A full buffer with no complete frame in it holds the head of a frame larger than the buffer, and the
                // header of that frame was already checked against the largest answer this client accepts.
                if (end == buffer.Length)
                    Array.Resize(ref buffer, 4 + BinaryPrimitives.ReadInt32LittleEndian(buffer));
            }
        }
        catch (Exception ex)
        {
            Fail(ex);
        }
    }

    /// <summary>Handles every whole frame in <c>buffer[start..end]</c> and moves <paramref name="start"/> past them.</summary>
    private int CompleteFrames(byte[] buffer, ref int start, int end)
    {
        int frames = 0;

        while (end - start >= NativeProtocol.HeaderLength)
        {
            ReadOnlySpan<byte> frame = buffer.AsSpan(start, end - start);

            NativeProtocol.ReadHeader(frame, out int length, out byte opcode, out byte flags, out uint requestId);

            if (length < NativeProtocol.MinFrameLength || length > settings.MaxAnswerFrameBytes)
                throw Violation("frame_length", $"The node sent a native frame with length {length}");

            if (frame.Length - 4 < length)
                break;

            Handle(opcode, flags, requestId, frame.Slice(NativeProtocol.HeaderLength, length - NativeProtocol.MinFrameLength));

            start += 4 + length;
            frames++;
        }

        return frames;
    }

    private void Handle(byte opcode, byte flags, uint requestId, ReadOnlySpan<byte> body)
    {
        if ((flags & ~NativeProtocol.KnownAnswerFlags) != 0)
            throw Violation("unknown_flag", $"The node sent flags 0x{flags:X2} on opcode 0x{opcode:X2}");

        switch (opcode)
        {
            case NativeProtocol.OpSet:
            case NativeProtocol.OpGet:
            case NativeProtocol.OpKeyValueEnvelope:
            case NativeProtocol.OpLockEnvelope:
            case NativeProtocol.OpSequenceEnvelope:
                HandleAnswer(opcode, flags, requestId, body);
                return;

            case NativeProtocol.OpError:
                HandleError(requestId, body);
                return;

            case NativeProtocol.OpPong:
            {
                CheckControl(opcode, flags, requestId);

                if (NativePing.TryDecode(body, out NativePing pong) != NativeDecodeResult.Ok)
                    throw Violation("malformed_body", "The node sent a Pong this client cannot read");

                // Tokens increase with each Ping, so a token above the last one was never sent. A Pong for an older
                // Ping can arrive after the next Ping left, when the node was slow.
                if (pong.Token == 0 || pong.Token > Volatile.Read(ref outstandingPing))
                    throw Violation("pong_token", $"The node sent a Pong with token {pong.Token}, which answers no Ping of this client");

                Volatile.Write(ref answeredPing, pong.Token);
                return;
            }

            case NativeProtocol.OpPing:
            {
                CheckControl(opcode, flags, requestId);

                if (NativePing.TryDecode(body, out NativePing ping) != NativeDecodeResult.Ok)
                    throw Violation("malformed_body", "The node sent a Ping this client cannot read");

                QueueControl(NativeProtocol.OpPong, in ping);
                return;
            }

            case NativeProtocol.OpGoAway:
            {
                CheckControl(opcode, flags, requestId);

                if (NativeGoAway.TryDecode(body, out NativeGoAway goAway) != NativeDecodeResult.Ok)
                    throw Violation("malformed_body", "The node sent a GoAway this client cannot read");

                Interlocked.CompareExchange(ref goAwayReason, (int)goAway.Reason, 0);
                StartDrain();
                goAwayReceived?.Invoke(goAway.Reason);
                return;
            }

            case NativeProtocol.OpSettings:
                CheckControl(opcode, flags, requestId);

                // The handshake read the node's settings; a later frame changes nothing in this version.
                if (NativeSettings.TryDecode(body, out _) != NativeDecodeResult.Ok)
                    throw Violation("malformed_body", "The node sent a Settings frame this client cannot read");

                return;

            default:
                throw Violation("unknown_opcode", $"The node sent opcode 0x{opcode:X2}");
        }
    }

    /// <summary>A control frame carries request id 0 and no answer flag.</summary>
    private static void CheckControl(byte opcode, byte flags, uint requestId)
    {
        if (requestId != 0 || flags != 0)
            throw Violation("request_id", $"The node sent control opcode 0x{opcode:X2} with request id {requestId} and flags 0x{flags:X2}");
    }

    private NativeOperation FindSlot(uint requestId, byte opcode, out NativeAnswerMatch match)
    {
        if (requestId == 0)
            throw Violation("request_id", $"The node answered opcode 0x{opcode:X2} with request id 0");

        int slot = (int)(requestId & 0xFFFF);
        ushort generation = (ushort)(requestId >> 16);

        NativeOperation[] table = Volatile.Read(ref operations);

        if (slot >= table.Length)
            throw Violation("request_id", $"The node answered request id {requestId}, which this connection never sent");

        NativeOperation operation = table[slot];
        match = operation.Match(generation, opcode);

        if (match is NativeAnswerMatch.NotOwed or NativeAnswerMatch.Mismatch)
            throw Violation("request_id", $"The node answered request id {requestId} with opcode 0x{opcode:X2}, which no request in flight matches");

        return operation;
    }

    private void HandleAnswer(byte opcode, byte flags, uint requestId, ReadOnlySpan<byte> body)
    {
        NativeOperation operation = FindSlot(requestId, opcode, out NativeAnswerMatch match);

        // The caller left: free the slot and skip the decode, because nobody reads the answer.
        if (match == NativeAnswerMatch.Abandoned)
        {
            operation.Complete(default);
            return;
        }

        NativeRouteHint route = default;
        bool hasRoute = (flags & NativeProtocol.FlagRouteHint) != 0;

        if (hasRoute)
        {
            if (NativeRouteHint.TryDecode(body, out route, out int consumed) != NativeDecodeResult.Ok)
                throw Violation("malformed_body", "The node sent a route hint this client cannot read");

            body = body[consumed..];
        }

        NativeAnswer answer;

        switch (opcode)
        {
            case NativeProtocol.OpSet:
            case NativeProtocol.OpGet:
                if (NativeReply.TryDecode(body, out NativeReply reply) != NativeDecodeResult.Ok)
                    throw Violation("malformed_body", "The node sent a reply this client cannot read");

                answer = new(in reply, in route, hasRoute);
                break;

            case NativeProtocol.OpKeyValueEnvelope:
                answer = new(Parse(GrpcBatchClientKeyValueResponse.Parser, body));
                break;

            case NativeProtocol.OpLockEnvelope:
                answer = new(Parse(GrpcBatchClientLockResponse.Parser, body));
                break;

            default:
                answer = new(Parse(GrpcBatchClientSequenceResponse.Parser, body));
                break;
        }

        operation.Complete(in answer);
    }

    private static T Parse<T>(MessageParser<T> parser, ReadOnlySpan<byte> body) where T : IMessage<T>
    {
        try
        {
            return parser.ParseFrom(body);
        }
        catch (InvalidProtocolBufferException ex)
        {
            NativeClientMetrics.RecordProtocolError("malformed_body");
            throw new NativeConnectionException("The node sent an envelope answer this client cannot read", ex);
        }
    }

    private void HandleError(uint requestId, ReadOnlySpan<byte> body)
    {
        if (NativeError.TryDecode(body, out NativeError error) != NativeDecodeResult.Ok)
            throw Violation("malformed_body", "The node sent an error frame this client cannot read");

        NativeClientMetrics.RecordErrorFrame(error.Code);

        if (requestId == 0)
            throw new NativeConnectionException($"The node ended the native connection with error {error.Code}: {error.Message}");

        NativeOperation operation = FindSlot(requestId, NativeProtocol.OpError, out NativeAnswerMatch match);

        operation.Complete(match == NativeAnswerMatch.Abandoned ? default : new NativeAnswer(error.Code, error.Message));
    }

    private static NativeConnectionException Violation(string reason, string message)
    {
        NativeClientMetrics.RecordProtocolError(reason);
        return new(message);
    }

    private async Task MaintainAsync()
    {
        try
        {
            while (await timer.WaitForNextTickAsync().ConfigureAwait(false))
                Maintain(Environment.TickCount64);
        }
        catch (Exception ex)
        {
            Fail(ex);
        }
    }

    /// <summary>Keepalive, the default deadline of callers with no token, and the drain time.</summary>
    private void Maintain(long now)
    {
        if (Volatile.Read(ref failure) is not null)
            return;

        if (settings.KeepAliveInterval > TimeSpan.Zero)
        {
            long lastFrame = Volatile.Read(ref lastFrameTicks);

            if (pingSentTicks != 0)
            {
                // The matching Pong, or any whole frame since the Ping, shows that the node reads and answers. A node
                // at its bound on requests in flight reads the Ping only after it sends answers, so an answer counts.
                if (Volatile.Read(ref answeredPing) == pingToken || lastFrame >= pingSentTicks)
                {
                    pingSentTicks = 0;
                }
                else if (now - pingSentTicks > (long)settings.KeepAliveTimeout.TotalMilliseconds)
                {
                    Fail(new NativeConnectionException($"The node did not answer a keepalive ping within {settings.KeepAliveTimeout}"));
                    return;
                }
            }
            else if (now - lastFrame >= (long)settings.KeepAliveInterval.TotalMilliseconds)
            {
                pingSentTicks = now;
                NativePing ping = new() { Token = ++pingToken };
                Volatile.Write(ref outstandingPing, ping.Token);
                QueueControl(NativeProtocol.OpPing, in ping);
            }
        }

        bool drainExpired;

        lock (gate)
        {
            NativeOperation[] table = operations;

            for (int i = 0; i < table.Length; i++)
            {
                NativeOperation operation = table[i];
                long deadline = operation.DeadlineTicks;

                if (deadline != 0 && now >= deadline && operation.IsPending)
                    operation.TryFail(new TaskCanceledException("The operation reached the default operation timeout of the client"));
            }

            drainExpired = draining != 0 && now - drainStartTicks > (long)settings.DrainTimeout.TotalMilliseconds;
        }

        if (drainExpired)
            Fail(new NativeConnectionException($"The native connection did not drain within {settings.DrainTimeout}"));
    }

    /// <summary>Ends the connection and fails every caller that waits on it. Safe to call more than once.</summary>
    private void Fail(Exception cause)
    {
        NativeOperation[] table;
        TaskCompletionSource? waiting;
        List<TaskCompletionSource<bool>>? refused;
        int outstanding;
        int late;

        lock (gate)
        {
            if (failure is not null)
                return;

            Volatile.Write(ref failure, cause);
            table = operations;

            outstanding = operations.Length - freeCount;
            late = lateSlots;

            waiting = room;
            room = null;

            refused = TakeWaitersLocked();
        }

        NativeClientMetrics.Connections.Add(-1);
        NativeClientMetrics.RequestsInFlight.Add(-outstanding);
        NativeClientMetrics.LateAnswerSlots.Add(-late);

        timer.Dispose();
        stream.Dispose();
        socket.Dispose();

        // Wakes the send loop so it sees the failure and ends.
        sendSignal.Release();

        // A caller that waits for room or for an admission sent nothing: it can go to another connection.
        waiting?.TrySetResult();

        if (refused is not null)
        {
            NativeRefusedException error = new("The native connection closed before the request was sent");

            foreach (TaskCompletionSource<bool> waiter in refused)
                waiter.TrySetException(error);
        }

        NativeConnectionException closed = cause as NativeConnectionException ?? new("The native connection is closed", cause);

        foreach (NativeOperation operation in table)
            operation.TryFail(closed);
    }

    public void Dispose() => Fail(new NativeConnectionException("The native connection was disposed"));
}
