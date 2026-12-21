/**
 * This file is part of Kahuna
 *
 * For the full copyright and license information, please view the LICENSE.txt
 * file that was distributed with this source code.
 */

using System.Buffers;
using System.Buffers.Binary;
using System.IO.Pipelines;
using System.Net;
using System.Net.Sockets;
using System.Text;
using Google.Protobuf;
using Grpc.Core;
using Kahuna.Client.Communication.Native;
using Kahuna.Communication.External;
using Kahuna.Communication.External.Native;
using Kahuna.Server.KeyValues;
using Kahuna.Server.Routing;
using Kahuna.Shared.Communication.Grpc;
using Kahuna.Shared.Communication.Native;
using Kahuna.Shared.KeyValue;
using Kommander.Time;
using Microsoft.AspNetCore.Connections;
using Microsoft.Extensions.Logging.Abstractions;

namespace Kahuna.Server.Tests;

internal sealed class NativeDuplexPipe(PipeReader input, PipeWriter output) : IDuplexPipe
{
    public PipeReader Input { get; } = input;

    public PipeWriter Output { get; } = output;
}

/// <summary>One frame as the test reads it from the node.</summary>
internal readonly record struct NativeTestFrame(byte Opcode, byte Flags, uint RequestId, byte[] Body);

/// <summary>Frame encoding and decoding for the tests that speak the protocol byte by byte.</summary>
internal static class NativeTestFrames
{
    public static byte[] Preface(byte version = NativeProtocol.Version)
    {
        byte[] preface = new byte[NativeProtocol.PrefaceLength];
        NativeProtocol.WritePreface(preface, version);
        return preface;
    }

    public static byte[] Frame(byte opcode, uint requestId, ReadOnlySpan<byte> body, byte flags = 0)
    {
        byte[] frame = new byte[NativeProtocol.HeaderLength + body.Length];
        NativeProtocol.WriteHeader(frame, body.Length, opcode, flags, requestId);
        body.CopyTo(frame.AsSpan(NativeProtocol.HeaderLength));
        return frame;
    }

    public static byte[] Frame<TMessage>(byte opcode, uint requestId, TMessage message, byte flags = 0) where TMessage : struct, INativeMessage
    {
        byte[] body = new byte[message.GetMaxEncodedLength()];
        int written = message.Encode(body);
        return Frame(opcode, requestId, body.AsSpan(0, written), flags);
    }

    public static byte[] Envelope(byte opcode, uint requestId, IMessage message) => Frame(opcode, requestId, message.ToByteArray());

    public static byte[] Set(uint requestId, string key, byte[]? value = null) =>
        Frame(NativeProtocol.OpSet, requestId, new NativeSetRequest { Key = key, Value = value ?? Encoding.UTF8.GetBytes(key), Flags = KeyValueFlags.Set });

    public static byte[] Get(uint requestId, string key) =>
        Frame(NativeProtocol.OpGet, requestId, new NativeGetRequest { Key = key });

    /// <summary>Reads one frame, or null when the node closed its side.</summary>
    public static async Task<NativeTestFrame?> ReadFrameAsync(PipeReader reader, CancellationToken cancellationToken)
    {
        byte[] lengthBytes = new byte[4];

        while (true)
        {
            ReadResult result = await reader.ReadAsync(cancellationToken);
            ReadOnlySequence<byte> buffer = result.Buffer;

            if (buffer.Length >= 4)
            {
                buffer.Slice(0, 4).CopyTo(lengthBytes);
                int length = BinaryPrimitives.ReadInt32LittleEndian(lengthBytes);

                if (buffer.Length >= 4 + length)
                {
                    byte[] frame = buffer.Slice(0, 4 + length).ToArray();
                    reader.AdvanceTo(buffer.GetPosition(4 + length));

                    NativeProtocol.ReadHeader(frame, out _, out byte opcode, out byte flags, out uint requestId);

                    return new(opcode, flags, requestId, frame[NativeProtocol.HeaderLength..]);
                }
            }

            if (result.IsCompleted)
            {
                reader.AdvanceTo(buffer.Start, buffer.End);
                return null;
            }

            reader.AdvanceTo(buffer.Start, buffer.End);
        }
    }

    /// <summary>Reads exactly <paramref name="count"/> bytes, or fewer when the node closed its side first.</summary>
    public static async Task<byte[]> ReadBytesAsync(PipeReader reader, int count, CancellationToken cancellationToken)
    {
        while (true)
        {
            ReadResult result = await reader.ReadAsync(cancellationToken);
            ReadOnlySequence<byte> buffer = result.Buffer;

            if (buffer.Length >= count)
            {
                byte[] bytes = buffer.Slice(0, count).ToArray();
                reader.AdvanceTo(buffer.GetPosition(count));
                return bytes;
            }

            if (result.IsCompleted)
            {
                byte[] rest = buffer.ToArray();
                reader.AdvanceTo(buffer.End);
                return rest;
            }

            reader.AdvanceTo(buffer.Start, buffer.End);
        }
    }

    public static NativeReply Reply(NativeTestFrame frame)
    {
        ReadOnlySpan<byte> body = frame.Body;

        if ((frame.Flags & NativeProtocol.FlagRouteHint) != 0)
        {
            Assert.Equal(NativeDecodeResult.Ok, NativeRouteHint.TryDecode(body, out _, out int consumed));
            body = body[consumed..];
        }

        Assert.Equal(NativeDecodeResult.Ok, NativeReply.TryDecode(body, out NativeReply reply));
        return reply;
    }

    public static NativeError Error(NativeTestFrame frame)
    {
        Assert.Equal(NativeProtocol.OpError, frame.Opcode);
        Assert.Equal(NativeDecodeResult.Ok, NativeError.TryDecode(frame.Body, out NativeError error));
        return error;
    }
}

/// <summary>
/// A node connection driven through in-memory pipes. The test writes the client's bytes and reads the node's.
/// </summary>
internal sealed class NativeServerHarness : IAsyncDisposable
{
    public NativeServerHarness(INativeOperations operations, NativeServerOptions options, PipeOptions? toClientOptions = null, NativeConnectionRegistry? registry = null)
    {
        ToClient = new(toClientOptions ?? PipeOptions.Default);

        DefaultConnectionContext context = new(
            "native-test-" + Guid.NewGuid().ToString("N"),
            new NativeDuplexPipe(ToServer.Reader, ToClient.Writer),
            new NativeDuplexPipe(ToClient.Reader, ToServer.Writer));

        Connection = new(operations, options, NullLogger.Instance, context, registry);

        Server = Task.Run(async () =>
        {
            try
            {
                await Connection.RunAsync();
            }
            finally
            {
                // Kestrel completes the transport when the handler returns; the harness does the same.
                await ToClient.Writer.CompleteAsync();
                await ToServer.Reader.CompleteAsync();
            }
        });
    }

    public Pipe ToServer { get; } = new();

    public Pipe ToClient { get; }

    public NativeServerConnection Connection { get; }

    public Task Server { get; }

    public static NativeServerOptions Options(int maxRequestsInFlight = 64, int maxFrameLength = 1024 * 1024) => new()
    {
        MaxFrameLength = maxFrameLength,
        MaxRequestsInFlight = maxRequestsInFlight,
        PrefaceTimeout = TimeSpan.FromSeconds(5),
        DrainTimeout = TimeSpan.FromSeconds(1)
    };

    public async Task SendAsync(byte[] bytes)
    {
        await ToServer.Writer.WriteAsync(bytes);
    }

    public Task<NativeTestFrame?> ReadFrameAsync() =>
        NativeTestFrames.ReadFrameAsync(ToClient.Reader, Timeout());

    /// <summary>Sends the preface and reads the node's preface and Settings frame.</summary>
    public async Task<NativeSettings> StartAsync()
    {
        await SendAsync(NativeTestFrames.Preface());

        byte[] preface = await NativeTestFrames.ReadBytesAsync(ToClient.Reader, NativeProtocol.PrefaceLength, Timeout());

        Assert.True(NativeProtocol.TryReadPreface(preface, out byte version));
        Assert.Equal(NativeProtocol.Version, version);

        NativeTestFrame? settings = await ReadFrameAsync();

        Assert.NotNull(settings);
        Assert.Equal(NativeProtocol.OpSettings, settings.Value.Opcode);
        Assert.Equal(0u, settings.Value.RequestId);
        Assert.Equal(NativeDecodeResult.Ok, NativeSettings.TryDecode(settings.Value.Body, out NativeSettings decoded));

        return decoded;
    }

    /// <summary>Waits for the node to end the connection.</summary>
    public async Task<bool> EndsAsync(TimeSpan within)
    {
        return await Task.WhenAny(Server, Task.Delay(within, TestContext.Current.CancellationToken)) == Server;
    }

    private static CancellationToken Timeout()
    {
        CancellationTokenSource timeout = CancellationTokenSource.CreateLinkedTokenSource(TestContext.Current.CancellationToken);
        timeout.CancelAfter(TimeSpan.FromSeconds(10));
        return timeout.Token;
    }

    public async ValueTask DisposeAsync()
    {
        await ToServer.Writer.CompleteAsync();
        await ToClient.Reader.CompleteAsync();

        await Task.WhenAny(Server, Task.Delay(TimeSpan.FromSeconds(5)));
    }
}

/// <summary>
/// Operations with fixed answers, so a test can check the connection alone. A gate holds every handler until the
/// test opens it. Each answer is a function of its key, so a test can check that every caller got its own answer.
/// </summary>
internal sealed class FakeNativeOperations : INativeOperations
{
    private int running;

    private int maxRunning;

    private int calls;

    private TaskCompletionSource? gate;

    public int Running => Volatile.Read(ref running);

    public int MaxRunning => Volatile.Read(ref maxRunning);

    public int Calls => Volatile.Read(ref calls);

    public bool Fail { get; set; }

    public RouteRecord? Route { get; set; }

    /// <summary>The cancellation token the last handler got.</summary>
    public CancellationToken LastToken { get; private set; }

    /// <summary>Holds every handler that starts from now on until <see cref="Open"/>.</summary>
    public void Hold()
    {
        Volatile.Write(ref gate, new(TaskCreationOptions.RunContinuationsAsynchronously));
    }

    public void Open()
    {
        Interlocked.Exchange(ref gate, null)?.TrySetResult();
    }

    public static long RevisionOf(string key)
    {
        long revision = 17;

        foreach (char c in key)
            revision = revision * 31 + c;

        return revision & long.MaxValue;
    }

    private async ValueTask EnterAsync(CancellationToken cancellationToken)
    {
        LastToken = cancellationToken;
        Interlocked.Increment(ref calls);
        int now = Interlocked.Increment(ref running);

        int seen;

        while (now > (seen = Volatile.Read(ref maxRunning)) && Interlocked.CompareExchange(ref maxRunning, now, seen) != seen)
        {
        }

        TaskCompletionSource? current = Volatile.Read(ref gate);

        if (current is not null)
            await current.Task;

        if (Fail)
            throw new InvalidOperationException("The handler failed");
    }

    private void Exit() => Interlocked.Decrement(ref running);

    public async ValueTask<KeyValueSetResult> SetAsync(KeyValueSetCall call, CancellationToken cancellationToken)
    {
        try
        {
            await EnterAsync(cancellationToken);
            return new(KeyValueResponseType.Set, RevisionOf(call.Key), new(1, 2, 3), 4, null, Route);
        }
        finally
        {
            Exit();
        }
    }

    public async ValueTask<KeyValueGetResult> GetAsync(KeyValueGetCall call, CancellationToken cancellationToken)
    {
        try
        {
            await EnterAsync(cancellationToken);

            ReadOnlyKeyValueEntry entry = new(Encoding.UTF8.GetBytes(call.Key), RevisionOf(call.Key), HLCTimestamp.Zero, HLCTimestamp.Zero, new(5, 6, 7), KeyValueState.Set);

            return new(KeyValueResponseType.Get, entry, 1, Route);
        }
        finally
        {
            Exit();
        }
    }

    public async ValueTask<GrpcBatchClientKeyValueResponse?> ExecuteKeyValueAsync(GrpcBatchClientKeyValueRequest request, ServerCallContext context)
    {
        try
        {
            await EnterAsync(context.CancellationToken);

            if (request.PayloadCase != GrpcBatchClientKeyValueRequest.PayloadOneofCase.TryGetKeyValue)
                return null;

            string key = request.TryGetKeyValue.Key;

            return new()
            {
                Type = GrpcClientBatchType.TryGetKeyValue,
                TryGetKeyValue = new()
                {
                    Type = GrpcKeyValueResponseType.TypeGot,
                    Value = ByteString.CopyFromUtf8(key),
                    Revision = RevisionOf(key)
                }
            };
        }
        finally
        {
            Exit();
        }
    }

    public async Task<GrpcBatchClientLockResponse?> ExecuteLockAsync(GrpcBatchClientLockRequest request, ServerCallContext context)
    {
        try
        {
            await EnterAsync(context.CancellationToken);

            if (request.PayloadCase != GrpcBatchClientLockRequest.PayloadOneofCase.TryLock)
                return null;

            return new()
            {
                Type = GrpcLockClientBatchType.TypeTryLock,
                TryLock = new() { Type = GrpcLockResponseType.LockResponseTypeLocked, FencingToken = RevisionOf(request.TryLock.Resource) }
            };
        }
        finally
        {
            Exit();
        }
    }

    public async Task<GrpcBatchClientSequenceResponse?> ExecuteSequenceAsync(GrpcBatchClientSequenceRequest request, ServerCallContext context)
    {
        try
        {
            await EnterAsync(context.CancellationToken);

            if (request.PayloadCase != GrpcBatchClientSequenceRequest.PayloadOneofCase.GetSequence)
                return null;

            return new() { Sequence = new() { Type = GrpcSequenceResponseType.SequenceSuccess } };
        }
        finally
        {
            Exit();
        }
    }
}

/// <summary>
/// A TCP listener that serves the native protocol with the node's connection logic over the given operations, so the
/// client connection can be tested against it in process.
/// </summary>
internal sealed class NativeTcpHost : IAsyncDisposable
{
    private readonly TcpListener listener = new(IPAddress.Loopback, 0);

    private readonly INativeOperations operations;

    private readonly NativeServerOptions options;

    private readonly Lock gate = new();

    private readonly List<(Socket Socket, NativeServerConnection Connection, Task Run)> accepted = [];

    private readonly Task acceptLoop;

    public NativeTcpHost(INativeOperations operations, NativeServerOptions options)
    {
        this.operations = operations;
        this.options = options;

        listener.Start();
        Port = ((IPEndPoint)listener.LocalEndpoint).Port;

        acceptLoop = Task.Run(AcceptAsync);
    }

    public int Port { get; }

    public string Endpoint => "tcp://127.0.0.1:" + Port;

    public int Accepted
    {
        get
        {
            lock (gate)
                return accepted.Count;
        }
    }

    /// <summary>Accepted connections that did not end yet.</summary>
    public int Open
    {
        get
        {
            lock (gate)
                return accepted.Count(a => !a.Run.IsCompleted);
        }
    }

    /// <summary>The connections the host accepted, in order.</summary>
    public NativeServerConnection[] Connections
    {
        get
        {
            lock (gate)
                return accepted.Select(a => a.Connection).ToArray();
        }
    }

    private async Task AcceptAsync()
    {
        while (true)
        {
            Socket socket;

            try
            {
                socket = await listener.AcceptSocketAsync();
            }
            catch (Exception ex) when (ex is SocketException or ObjectDisposedException)
            {
                return;
            }

            socket.NoDelay = true;

            NetworkStream stream = new(socket, ownsSocket: false);
            PipeReader input = PipeReader.Create(stream);
            PipeWriter output = PipeWriter.Create(stream);

            DefaultConnectionContext context = new(
                "native-host-" + Guid.NewGuid().ToString("N"),
                new NativeDuplexPipe(input, output),
                new NativeDuplexPipe(input, output));

            NativeServerConnection connection = new(operations, options, NullLogger.Instance, context, registry: null);

            Task run = Task.Run(async () =>
            {
                try
                {
                    await connection.RunAsync();
                }
                finally
                {
                    await output.CompleteAsync();
                    await input.CompleteAsync();
                    socket.Dispose();
                }
            });

            lock (gate)
                accepted.Add((socket, connection, run));
        }
    }

    public void GoAwayAll(NativeGoAwayReason reason)
    {
        lock (gate)
        {
            foreach ((Socket _, NativeServerConnection connection, Task _) in accepted)
                connection.GoAway(reason);
        }
    }

    /// <summary>Cuts every accepted connection without a word, as a crash of the node would.</summary>
    public void KillAll()
    {
        lock (gate)
        {
            foreach ((Socket socket, NativeServerConnection _, Task _) in accepted)
            {
                try
                {
                    socket.Shutdown(SocketShutdown.Both);
                }
                catch (Exception ex) when (ex is SocketException or ObjectDisposedException)
                {
                    // The connection already ended.
                }

                socket.Dispose();
            }
        }
    }

    public async ValueTask DisposeAsync()
    {
        listener.Stop();
        await acceptLoop;

        KillAll();

        Task[] runs;

        lock (gate)
            runs = accepted.Select(a => a.Run).ToArray();

        await Task.WhenAny(Task.WhenAll(runs), Task.Delay(TimeSpan.FromSeconds(5)));
    }
}

/// <summary>
/// A TCP peer that completes the handshake of a node and then does only what the test tells it, so a test can send
/// the client frames that a node of this version never sends, or send nothing at all.
/// </summary>
internal sealed class NativeScriptedPeer : IAsyncDisposable
{
    private readonly TcpListener listener = new(IPAddress.Loopback, 0);

    private readonly Task<Socket> accepted;

    public NativeScriptedPeer(int maxFrameLength = 1024 * 1024, int maxRequestsInFlight = 16)
    {
        listener.Start();
        Port = ((IPEndPoint)listener.LocalEndpoint).Port;

        accepted = AcceptAsync(new NativeSettings { MaxFrameLength = maxFrameLength, MaxRequestsInFlight = maxRequestsInFlight });
    }

    public int Port { get; }

    public string Endpoint => "tcp://127.0.0.1:" + Port;

    public NativeEndpointAddress Address => new("127.0.0.1", Port, false);

    private async Task<Socket> AcceptAsync(NativeSettings settings)
    {
        Socket socket = await listener.AcceptSocketAsync();
        socket.NoDelay = true;

        await ReceiveExactlyAsync(socket, NativeProtocol.PrefaceLength);

        await socket.SendAsync(NativeTestFrames.Preface(), SocketFlags.None);
        await socket.SendAsync(NativeTestFrames.Frame(NativeProtocol.OpSettings, 0, settings), SocketFlags.None);

        return socket;
    }

    /// <summary>Reads the next frame the client sends.</summary>
    public async Task<NativeTestFrame> ReadFrameAsync()
    {
        Socket socket = await accepted;

        byte[] lengthBytes = await ReceiveExactlyAsync(socket, 4);
        int length = BinaryPrimitives.ReadInt32LittleEndian(lengthBytes);

        byte[] rest = await ReceiveExactlyAsync(socket, length);

        byte[] frame = new byte[4 + length];
        lengthBytes.CopyTo(frame, 0);
        rest.CopyTo(frame, 4);

        NativeProtocol.ReadHeader(frame, out _, out byte opcode, out byte flags, out uint requestId);

        return new(opcode, flags, requestId, frame[NativeProtocol.HeaderLength..]);
    }

    public async Task SendAsync(byte[] bytes)
    {
        Socket socket = await accepted;
        await socket.SendAsync(bytes, SocketFlags.None);
    }

    private static async Task<byte[]> ReceiveExactlyAsync(Socket socket, int count)
    {
        using CancellationTokenSource timeout = new(TimeSpan.FromSeconds(10));

        byte[] bytes = new byte[count];
        int read = 0;

        while (read < count)
        {
            int received = await socket.ReceiveAsync(bytes.AsMemory(read), SocketFlags.None, timeout.Token);

            if (received == 0)
                throw new IOException("The client closed the connection");

            read += received;
        }

        return bytes;
    }

    public async ValueTask DisposeAsync()
    {
        listener.Stop();

        try
        {
            Socket socket = await accepted.WaitAsync(TimeSpan.FromSeconds(1));
            socket.Dispose();
        }
        catch (Exception ex) when (ex is TimeoutException or SocketException or ObjectDisposedException or IOException or OperationCanceledException)
        {
            // No client connected, or the handshake did not complete.
        }
    }
}
