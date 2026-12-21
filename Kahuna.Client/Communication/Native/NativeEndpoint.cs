/**
 * This file is part of Kahuna
 *
 * For the full copyright and license information, please view the LICENSE.txt
 * file that was distributed with this source code.
 */

using System.Runtime.CompilerServices;
using Google.Protobuf;
using Kahuna.Shared.Communication.Native;

namespace Kahuna.Client.Communication.Native;

/// <summary>
/// The native connections to one node. A connection that failed or stopped taking requests is replaced at its next
/// use. After a failed connect, the endpoint refuses new connects for a backoff time that doubles up to a cap, with
/// jitter, so a node that is down is not dialed by every request.
///
/// <para>The endpoint tells its owner when its address can be out of date: when the node sends GoAway because it
/// leaves the cluster or shuts down, and after every <see cref="StaleAfterConnectFailures"/> failed connects in a row.
/// The owner then asks the node for its endpoint again. An endpoint that a newer one replaced is retired: it opens no
/// new connection, and its connections close when their requests in flight end.</para>
/// </summary>
internal sealed class NativeEndpoint : IDisposable
{
    private const int MaxSendAttempts = 3;

    private const int StaleAfterConnectFailures = 3;

    private static readonly TimeSpan FirstBackoff = TimeSpan.FromMilliseconds(50);

    private static readonly TimeSpan MaxBackoff = TimeSpan.FromSeconds(5);

    private readonly NativeConnectionSettings settings;

    /// <summary>Called with the endpoint, and true when the node announced that it goes away. Runs with no lock held.</summary>
    private readonly Action<NativeEndpoint, bool>? stale;

    private readonly Action<NativeGoAwayReason> goAwayReceived;

    private readonly Lock gate = new();

    private readonly Task<NativeConnection>?[] connections;

    // Every connection the endpoint opened that is not known to be closed, the draining ones included. Guarded by the
    // gate.
    private readonly List<NativeConnection> opened = [];

    // Requests sent by the connections that closed and left the list. Guarded by the gate.
    private long closedRequests;

    private int next;

    private int connectFailures;

    private long retryAfterTicks;

    private bool retired;

    private bool disposed;

    public NativeEndpoint(NativeEndpointAddress address, NativeConnectionSettings settings, int connectionsPerEndpoint, Action<NativeEndpoint, bool>? stale = null)
    {
        ArgumentOutOfRangeException.ThrowIfLessThan(connectionsPerEndpoint, 1);

        Address = address;
        this.settings = settings;
        this.stale = stale;
        connections = new Task<NativeConnection>?[connectionsPerEndpoint];
        goAwayReceived = OnGoAway;
    }

    public NativeEndpointAddress Address { get; }

    /// <summary>Requests the connections of this endpoint put in their send buffers.</summary>
    public long RequestsSent
    {
        get
        {
            lock (gate)
            {
                PruneLocked();

                long total = closedRequests;

                foreach (NativeConnection connection in opened)
                    total += connection.RequestsSent;

                return total;
            }
        }
    }

    /// <summary>Connections of this endpoint that did not close yet.</summary>
    public int OpenConnections
    {
        get
        {
            lock (gate)
            {
                PruneLocked();
                return opened.Count;
            }
        }
    }

    /// <summary>
    /// Sends one request and returns the node's answer. A caller with no token of its own gets the default operation
    /// timeout of the client, counted from this call.
    /// </summary>
    public ValueTask<NativeAnswer> SendAsync<TRequest>(byte opcode, TRequest request, CancellationToken cancellationToken)
        where TRequest : struct, INativeMessage =>
        SendAsync(opcode, request, NativeDeadline.For(settings.OperationTimeout, cancellationToken), cancellationToken);

    /// <summary>
    /// Sends one request and returns the node's answer. A request that a connection refused before it was sent goes
    /// again on another connection, at most <see cref="MaxSendAttempts"/> times in all. The deadline, in
    /// <see cref="Environment.TickCount64"/> units or 0 for none, covers the connect and every attempt.
    /// </summary>
    [AsyncMethodBuilder(typeof(PoolingAsyncValueTaskMethodBuilder<>))]
    public async ValueTask<NativeAnswer> SendAsync<TRequest>(byte opcode, TRequest request, long deadlineTicks, CancellationToken cancellationToken)
        where TRequest : struct, INativeMessage
    {
        for (int attempt = 1; ; attempt++)
        {
            NativeConnection connection = await GetConnectionAsync(deadlineTicks, cancellationToken).ConfigureAwait(false);

            NativeAnswer answer;

            try
            {
                answer = await connection.SendAsync(opcode, in request, deadlineTicks, cancellationToken).ConfigureAwait(false);
            }
            catch (NativeRefusedException) when (attempt < MaxSendAttempts)
            {
                continue;
            }

            // The node refused the request after a GoAway, before it ran it.
            if (answer.IsError && answer.ErrorCode == NativeErrorCode.Refused && attempt < MaxSendAttempts)
                continue;

            return answer;
        }
    }

    /// <summary>Sends a protobuf envelope and returns the parsed answer, or the error the node sent for it.</summary>
    public ValueTask<NativeAnswer> SendEnvelopeAsync(byte opcode, IMessage message, long deadlineTicks, CancellationToken cancellationToken) =>
        SendAsync(opcode, new ProtobufBody(message), deadlineTicks, cancellationToken);

    /// <summary>
    /// Stops the endpoint after a newer one replaced it: it opens no new connection, and each connection closes when
    /// its requests in flight end.
    /// </summary>
    public void Retire()
    {
        NativeConnection[] draining;

        lock (gate)
        {
            if (retired || disposed)
                return;

            retired = true;
            draining = [.. opened];
        }

        foreach (NativeConnection connection in draining)
            connection.StartDrain();
    }

    private ValueTask<NativeConnection> GetConnectionAsync(long deadlineTicks, CancellationToken cancellationToken)
    {
        int index = connections.Length == 1 ? 0 : (int)((uint)Interlocked.Increment(ref next) % (uint)connections.Length);

        Task<NativeConnection>? task = Volatile.Read(ref connections[index]);

        if (task is { IsCompletedSuccessfully: true } && task.Result.IsUsable)
            return new(task.Result);

        return new(NativeDeadline.WaitAsync(ConnectAsync(index), deadlineTicks, cancellationToken));
    }

    private Task<NativeConnection> ConnectAsync(int index)
    {
        lock (gate)
        {
            ObjectDisposedException.ThrowIf(disposed, this);

            Task<NativeConnection>? task = connections[index];

            if (task is not null && !task.IsFaulted && !task.IsCanceled && (!task.IsCompletedSuccessfully || task.Result.IsUsable))
                return task;

            if (retired)
                return Task.FromException<NativeConnection>(new NativeConnectionException($"The native endpoint {Address} was replaced by a newer endpoint of its node"));

            long now = Environment.TickCount64;

            if (now < retryAfterTicks)
                return Task.FromException<NativeConnection>(
                    new NativeConnectionException($"The native endpoint {Address} failed to connect; the next attempt is in {retryAfterTicks - now} ms"));

            // The connect belongs to the endpoint, not to the caller that happened to start it.
            task = ConnectCoreAsync();
            connections[index] = task;

            return task;
        }
    }

    private async Task<NativeConnection> ConnectCoreAsync()
    {
        NativeConnection connection;

        try
        {
            connection = await NativeConnection.ConnectAsync(Address, settings, CancellationToken.None, goAwayReceived).ConfigureAwait(false);
        }
        catch
        {
            bool becameStale;

            lock (gate)
            {
                connectFailures++;
                retryAfterTicks = Environment.TickCount64 + (long)Backoff(connectFailures).TotalMilliseconds;
                becameStale = connectFailures % StaleAfterConnectFailures == 0;
            }

            if (becameStale)
                stale?.Invoke(this, false);

            throw;
        }

        bool keep;
        bool drain;

        lock (gate)
        {
            connectFailures = 0;
            retryAfterTicks = 0;

            // The list holds the connection before the task completes, so a disposal from now on closes it.
            keep = !disposed;
            drain = retired;

            if (keep)
            {
                PruneLocked();
                opened.Add(connection);
            }
        }

        if (!keep)
        {
            connection.Dispose();
            throw new ObjectDisposedException(nameof(NativeEndpoint));
        }

        // The endpoint was retired while the connect ran: the connection takes no request and closes.
        if (drain)
            connection.StartDrain();

        return connection;
    }

    /// <summary>Moves the counts of closed connections out of the list. Called under the gate.</summary>
    private void PruneLocked()
    {
        for (int i = opened.Count - 1; i >= 0; i--)
        {
            NativeConnection connection = opened[i];

            if (!connection.IsClosed)
                continue;

            closedRequests += connection.RequestsSent;
            opened.RemoveAt(i);
        }
    }

    /// <summary>Runs on the receive loop of a connection that got GoAway.</summary>
    private void OnGoAway(NativeGoAwayReason reason)
    {
        if (reason is NativeGoAwayReason.Leave or NativeGoAwayReason.Shutdown)
            stale?.Invoke(this, true);
    }

    /// <summary>The wait after the given count of failed connects in a row: doubling from 50 ms up to 5 s, ±20 % jitter.</summary>
    internal static TimeSpan Backoff(int failures)
    {
        double milliseconds = FirstBackoff.TotalMilliseconds * Math.Pow(2, Math.Min(failures - 1, 16));
        milliseconds = Math.Min(milliseconds, MaxBackoff.TotalMilliseconds);

        return TimeSpan.FromMilliseconds(milliseconds * (0.8 + Random.Shared.NextDouble() * 0.4));
    }

    /// <summary>Closes every connection of the endpoint, the draining ones included, and refuses new connects.</summary>
    public void Dispose()
    {
        NativeConnection[] closing;

        lock (gate)
        {
            if (disposed)
                return;

            disposed = true;

            PruneLocked();
            closing = [.. opened];
        }

        foreach (NativeConnection connection in closing)
            connection.Dispose();
    }

    /// <summary>A protobuf message as the body of a native frame, with its size computed once.</summary>
    private readonly struct ProtobufBody(IMessage message) : INativeMessage
    {
        private readonly int size = message.CalculateSize();

        public int GetMaxEncodedLength() => size;

        public int GetEncodedLength() => size;

        public int Encode(Span<byte> destination)
        {
            message.WriteTo(destination[..size]);
            return size;
        }
    }
}
