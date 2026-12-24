/**
 * This file is part of Kahuna
 *
 * For the full copyright and license information, please view the LICENSE.txt
 * file that was distributed with this source code.
 */

using System.Net;
using System.Net.Sockets;
using System.Runtime.CompilerServices;
using System.Text;
using Grpc.Core;
using Kahuna.Client;
using Kahuna.Client.Communication;
using Kahuna.Client.Communication.Native;
using Kahuna.Communication.External.Native;
using Kahuna.Shared.Communication.Native;
using Kahuna.Shared.KeyValue;
using Kommander.Time;

namespace Kahuna.Server.Tests;

/// <summary>
/// The client side of the native protocol against the node's connection logic over loopback TCP: answers reach their
/// own callers under concurrency, cancellation and late answers keep the slot until the answer arrives, the in-flight
/// and frame bounds hold, and the endpoint reconnects after a loss and moves away from a connection that got GoAway.
/// A scripted peer sends the frames that a node of this version never sends.
/// </summary>
public sealed class TestNativeClientConnection
{
    private static NativeConnectionSettings Settings(int maxRequestsInFlight = 4096) => new()
    {
        MaxRequestsInFlight = maxRequestsInFlight,
        KeepAliveInterval = TimeSpan.Zero,
        ConnectTimeout = TimeSpan.FromSeconds(5),
        OperationTimeout = TimeSpan.FromSeconds(30)
    };

    private static NativeEndpointAddress Address(NativeTcpHost host)
    {
        Assert.True(NativeEndpointAddress.TryParse(host.Endpoint, defaultTls: true, out NativeEndpointAddress? address));
        return address!;
    }

    private static Task<NativeConnection> ConnectAsync(NativeTcpHost host, NativeConnectionSettings settings) =>
        NativeConnection.ConnectAsync(Address(host), settings, TestContext.Current.CancellationToken);

    private static NativeGetRequest Get(string key) => new() { Key = key };

    [Fact]
    public async Task EveryCallerGetsItsOwnAnswerUnderConcurrency()
    {
        FakeNativeOperations operations = new();
        await using NativeTcpHost host = new(operations, NativeServerHarness.Options(maxRequestsInFlight: 256));
        using NativeConnection connection = await ConnectAsync(host, Settings(maxRequestsInFlight: 32));

        Assert.Equal(32, connection.MaxRequestsInFlight);

        Task[] callers = new Task[4_000];

        for (int i = 0; i < callers.Length; i++)
        {
            string key = "concurrent/" + i;

            callers[i] = Task.Run(async () =>
            {
                NativeAnswer answer = await connection.SendAsync(NativeProtocol.OpGet, Get(key), CancellationToken.None);

                Assert.Equal(KeyValueResponseType.Get, answer.Reply.Type);
                Assert.Equal(Encoding.UTF8.GetBytes(key), answer.Reply.Value);
                Assert.Equal(FakeNativeOperations.RevisionOf(key), answer.Reply.Revision);
            }, TestContext.Current.CancellationToken);
        }

        await Task.WhenAll(callers);

        Assert.Equal(0, connection.RequestsInFlight);
        Assert.Equal(0, connection.LateAnswerSlots);
        Assert.True(operations.MaxRunning <= 32, $"max running {operations.MaxRunning}");
        Assert.Equal(1, host.Accepted);
    }

    [Fact]
    public async Task TheClientAdmitsNoMoreRequestsThanTheNodeAllows()
    {
        FakeNativeOperations operations = new();
        operations.Hold();

        await using NativeTcpHost host = new(operations, NativeServerHarness.Options(maxRequestsInFlight: 4));
        using NativeConnection connection = await ConnectAsync(host, Settings());

        Assert.Equal(4, connection.MaxRequestsInFlight);

        Task<NativeAnswer>[] answers = new Task<NativeAnswer>[10];

        for (int i = 0; i < answers.Length; i++)
            answers[i] = connection.SendAsync(NativeProtocol.OpGet, Get("admitted/" + i), CancellationToken.None).AsTask();

        await WaitUntilAsync(() => operations.Running == 4);

        Assert.Equal(4, connection.RequestsInFlight);

        operations.Open();

        for (int i = 0; i < answers.Length; i++)
            Assert.Equal(Encoding.UTF8.GetBytes("admitted/" + i), (await answers[i]).Reply.Value);

        Assert.Equal(0, connection.RequestsInFlight);
        Assert.Equal(4, operations.MaxRunning);
    }

    [Fact]
    public async Task ARequestWithACancelledTokenIsNotSent()
    {
        FakeNativeOperations operations = new();
        await using NativeTcpHost host = new(operations, NativeServerHarness.Options());
        using NativeConnection connection = await ConnectAsync(host, Settings());

        using CancellationTokenSource cancelled = new();
        await cancelled.CancelAsync();

        NativeSetRequest write = new() { Key = "cancelled", Value = "value"u8.ToArray(), Flags = KeyValueFlags.Set };

        await Assert.ThrowsAnyAsync<OperationCanceledException>(async () =>
            await connection.SendAsync(NativeProtocol.OpSet, write, cancelled.Token));

        Assert.Equal(0, connection.RequestsInFlight);
        Assert.Equal(0, connection.RequestsSent);

        NativeAnswer next = await connection.SendAsync(NativeProtocol.OpGet, Get("after-cancel"), CancellationToken.None);

        // Only the later request reached the node.
        Assert.Equal("after-cancel"u8.ToArray(), next.Reply.Value);
        Assert.Equal(1, operations.Calls);
        Assert.Equal(1, connection.RequestsSent);
        Assert.True(connection.IsUsable);
    }

    [Fact]
    public async Task AWriteWithACancelledTokenOnAWarmEndpointIsNotSent()
    {
        FakeNativeOperations operations = new();
        await using NativeTcpHost host = new(operations, NativeServerHarness.Options());
        using NativeEndpoint endpoint = new(Address(host), Settings(), connectionsPerEndpoint: 1);

        await endpoint.SendAsync(NativeProtocol.OpGet, Get("warm"), TestContext.Current.CancellationToken);

        using CancellationTokenSource cancelled = new();
        await cancelled.CancelAsync();

        NativeSetRequest write = new() { Key = "cancelled", Value = "value"u8.ToArray(), Flags = KeyValueFlags.Set };

        await Assert.ThrowsAnyAsync<OperationCanceledException>(async () =>
            await endpoint.SendAsync(NativeProtocol.OpSet, write, cancelled.Token));

        // A frame in the send buffer would reach the node within this time.
        await Task.Delay(200, TestContext.Current.CancellationToken);

        Assert.Equal(1, operations.Calls);
        Assert.Equal(1, endpoint.RequestsSent);
    }

    [Fact]
    public async Task ACallerWithACancelledTokenDoesNotWaitForAnAdmission()
    {
        FakeNativeOperations operations = new();
        operations.Hold();

        await using NativeTcpHost host = new(operations, NativeServerHarness.Options(maxRequestsInFlight: 1));
        using NativeConnection connection = await ConnectAsync(host, Settings());

        Task<NativeAnswer> held = connection.SendAsync(NativeProtocol.OpGet, Get("held"), CancellationToken.None).AsTask();

        await WaitUntilAsync(() => operations.Running == 1);

        using CancellationTokenSource cancelled = new();
        await cancelled.CancelAsync();

        await Assert.ThrowsAnyAsync<OperationCanceledException>(async () =>
            await connection.SendAsync(NativeProtocol.OpGet, Get("cancelled"), cancelled.Token));

        Assert.Equal(0, connection.WaitingForAdmission);

        operations.Open();
        await held;

        Assert.Equal(1, operations.Calls);
        Assert.Equal(0, connection.RequestsInFlight);
    }

    [Fact]
    public async Task CancelledWaitersLeaveTheAdmissionQueueAtOnce()
    {
        FakeNativeOperations operations = new();
        operations.Hold();

        await using NativeTcpHost host = new(operations, NativeServerHarness.Options(maxRequestsInFlight: 1));
        using NativeConnection connection = await ConnectAsync(host, Settings());

        Task<NativeAnswer> held = connection.SendAsync(NativeProtocol.OpGet, Get("held"), CancellationToken.None).AsTask();

        await WaitUntilAsync(() => operations.Running == 1);

        using CancellationTokenSource leave = new();

        Task<NativeAnswer>[] waiting = new Task<NativeAnswer>[100];

        for (int i = 0; i < waiting.Length; i++)
            waiting[i] = connection.SendAsync(NativeProtocol.OpGet, Get("waiting/" + i), leave.Token).AsTask();

        Assert.Equal(waiting.Length, connection.WaitingForAdmission);

        await leave.CancelAsync();

        foreach (Task<NativeAnswer> answer in waiting)
            await Assert.ThrowsAnyAsync<OperationCanceledException>(async () => await answer);

        // The handler still holds the only admission, and no cancelled caller stays in the queue.
        Assert.Equal(0, connection.WaitingForAdmission);
        Assert.Equal(1, connection.RequestsInFlight);

        operations.Open();
        await held;

        Assert.Equal(0, connection.RequestsInFlight);
        Assert.Equal(1, operations.Calls);
    }

    [Fact]
    public async Task ACancellationThatRacesAGrantLosesNoAdmission()
    {
        FakeNativeOperations operations = new();
        await using NativeTcpHost host = new(operations, NativeServerHarness.Options(maxRequestsInFlight: 2));
        using NativeConnection connection = await ConnectAsync(host, Settings());

        for (int round = 0; round < 200; round++)
        {
            operations.Hold();

            Task<NativeAnswer> first = connection.SendAsync(NativeProtocol.OpGet, Get("first/" + round), CancellationToken.None).AsTask();
            Task<NativeAnswer> second = connection.SendAsync(NativeProtocol.OpGet, Get("second/" + round), CancellationToken.None).AsTask();

            using CancellationTokenSource leave = new();
            Task<NativeAnswer> waiting = connection.SendAsync(NativeProtocol.OpGet, Get("waiting/" + round), leave.Token).AsTask();

            // The release of the admissions and the cancellation of the waiter run at the same time.
            await Task.WhenAll(
                Task.Run(operations.Open, TestContext.Current.CancellationToken),
                Task.Run(leave.Cancel, TestContext.Current.CancellationToken));

            await first;
            await second;

            try
            {
                NativeAnswer answer = await waiting;
                Assert.Equal(Encoding.UTF8.GetBytes("waiting/" + round), answer.Reply.Value);
            }
            catch (OperationCanceledException)
            {
                // The cancellation came first.
            }

            await WaitUntilAsync(() => connection.RequestsInFlight == 0 && connection.LateAnswerSlots == 0);

            Assert.Equal(0, connection.WaitingForAdmission);
            Assert.True(connection.IsUsable, $"round {round}");
        }
    }

    [Fact]
    public async Task ALateAnswerNeverReachesTheNextCallerOfItsSlot()
    {
        FakeNativeOperations operations = new();
        operations.Hold();

        await using NativeTcpHost host = new(operations, NativeServerHarness.Options());
        using NativeConnection connection = await ConnectAsync(host, Settings(maxRequestsInFlight: 2));

        using CancellationTokenSource leave = new();

        Task<NativeAnswer> abandoned = connection.SendAsync(NativeProtocol.OpGet, Get("late"), leave.Token).AsTask();

        await WaitUntilAsync(() => operations.Running == 1);
        await leave.CancelAsync();

        await Assert.ThrowsAnyAsync<OperationCanceledException>(async () => await abandoned);

        // The slot waits for its answer, so the admission stays taken.
        Assert.Equal(1, connection.LateAnswerSlots);
        Assert.Equal(1, connection.RequestsInFlight);

        Task<NativeAnswer> next = connection.SendAsync(NativeProtocol.OpGet, Get("next"), CancellationToken.None).AsTask();

        operations.Open();

        NativeAnswer answer = await next;

        Assert.Equal("next"u8.ToArray(), answer.Reply.Value);

        // The node can answer the two requests in any order, so the late answer can arrive after this one.
        await WaitUntilAsync(() => connection.LateAnswerSlots == 0 && connection.RequestsInFlight == 0);
    }

    [Fact]
    public async Task TooManyLateAnswerSlotsDrainTheConnection()
    {
        FakeNativeOperations operations = new();
        operations.Hold();

        await using NativeTcpHost host = new(operations, NativeServerHarness.Options());
        using NativeConnection connection = await ConnectAsync(host, Settings() with { LateAnswerSlotLimit = 2 });

        using CancellationTokenSource leave = new();

        Task<NativeAnswer>[] abandoned = new Task<NativeAnswer>[3];

        for (int i = 0; i < abandoned.Length; i++)
            abandoned[i] = connection.SendAsync(NativeProtocol.OpGet, Get("drain/" + i), leave.Token).AsTask();

        await WaitUntilAsync(() => operations.Running == 3);
        await leave.CancelAsync();

        foreach (Task<NativeAnswer> answer in abandoned)
            await Assert.ThrowsAnyAsync<OperationCanceledException>(async () => await answer);

        Assert.False(connection.IsUsable);
        Assert.False(connection.IsClosed);

        await Assert.ThrowsAsync<NativeRefusedException>(async () =>
            await connection.SendAsync(NativeProtocol.OpGet, Get("refused"), CancellationToken.None));

        operations.Open();

        // The last late answer ends the drain.
        await WaitUntilAsync(() => connection.IsClosed);
    }

    [Fact]
    public async Task LateSlotsThatHoldEveryAdmissionDrainTheConnection()
    {
        FakeNativeOperations operations = new();
        operations.Hold();

        await using NativeTcpHost host = new(operations, NativeServerHarness.Options(maxRequestsInFlight: 1));
        using NativeConnection connection = await ConnectAsync(host, Settings());

        using CancellationTokenSource leave = new();

        Task<NativeAnswer> abandoned = connection.SendAsync(NativeProtocol.OpGet, Get("late"), leave.Token).AsTask();

        await WaitUntilAsync(() => operations.Running == 1);
        await leave.CancelAsync();

        await Assert.ThrowsAnyAsync<OperationCanceledException>(async () => await abandoned);

        // The late slot holds the only admission, far below the late-slot limit: no new request could ever run here.
        Assert.False(connection.IsUsable);

        await Assert.ThrowsAsync<NativeRefusedException>(async () =>
            await connection.SendAsync(NativeProtocol.OpGet, Get("refused"), CancellationToken.None));

        operations.Open();

        await WaitUntilAsync(() => connection.IsClosed);
    }

    [Fact]
    public async Task ALateSlotLimitOfZeroDrainsAtTheFirstLateSlot()
    {
        FakeNativeOperations operations = new();
        operations.Hold();

        await using NativeTcpHost host = new(operations, NativeServerHarness.Options());
        using NativeConnection connection = await ConnectAsync(host, NativeCommunication.CreateSettings(new KahunaOptions { NativeLateAnswerSlotLimit = 0, NativeKeepAliveInterval = TimeSpan.Zero }));

        using CancellationTokenSource leave = new();

        Task<NativeAnswer> abandoned = connection.SendAsync(NativeProtocol.OpGet, Get("late"), leave.Token).AsTask();

        await WaitUntilAsync(() => operations.Running == 1);
        await leave.CancelAsync();

        await Assert.ThrowsAnyAsync<OperationCanceledException>(async () => await abandoned);

        Assert.False(connection.IsUsable);

        operations.Open();
    }

    [Fact]
    public async Task HealthyAnswersAreNeverCountedAsLateSlots()
    {
        FakeNativeOperations operations = new();
        await using NativeTcpHost host = new(operations, NativeServerHarness.Options(maxRequestsInFlight: 256));

        // A limit of zero drains at the first late slot, so one answer counted as late would show.
        using NativeConnection connection = await ConnectAsync(host, Settings(maxRequestsInFlight: 64) with { LateAnswerSlotLimit = 0 });

        Task[] callers = new Task[8];

        for (int c = 0; c < callers.Length; c++)
        {
            int caller = c;

            callers[c] = Task.Run(async () =>
            {
                for (int i = 0; i < 2_500; i++)
                {
                    string key = "healthy/" + caller + "/" + i;
                    NativeAnswer answer = await connection.SendAsync(NativeProtocol.OpGet, Get(key), CancellationToken.None);
                    Assert.Equal(Encoding.UTF8.GetBytes(key), answer.Reply.Value);
                }
            }, TestContext.Current.CancellationToken);
        }

        await Task.WhenAll(callers);

        Assert.True(connection.IsUsable);
        Assert.Equal(0, connection.LateAnswerSlots);
        Assert.Equal(0, connection.RequestsInFlight);
    }

    [Fact]
    public async Task AFreeSlotDoesNotKeepTheAnswerOfItsLastRequest()
    {
        FakeNativeOperations operations = new();
        await using NativeTcpHost host = new(operations, NativeServerHarness.Options());
        using NativeConnection connection = await ConnectAsync(host, Settings());

        // The fake node answers a get with the bytes of its key.
        WeakReference value = await ReadAndDropAsync(connection, new string('v', 40_000));

        // Leave the thread that completed the read, where a frame of the helper can still be on the stack.
        await Task.Yield();

        for (int i = 0; i < 3 && value.IsAlive; i++)
        {
            GC.Collect();
            GC.WaitForPendingFinalizers();
        }

        Assert.False(value.IsAlive);
        Assert.True(connection.IsUsable);
    }

    [MethodImpl(MethodImplOptions.NoInlining)]
    private static async Task<WeakReference> ReadAndDropAsync(NativeConnection connection, string key)
    {
        NativeAnswer answer = await connection.SendAsync(NativeProtocol.OpGet, Get(key), CancellationToken.None);

        Assert.Equal(key.Length, answer.Reply.Value!.Length);

        return new(answer.Reply.Value);
    }

    [Fact]
    public async Task TheDefaultTimeoutCoversTheWaitForAnAdmission()
    {
        FakeNativeOperations operations = new();
        operations.Hold();

        await using NativeTcpHost host = new(operations, NativeServerHarness.Options(maxRequestsInFlight: 1));
        using NativeConnection connection = await ConnectAsync(host, Settings() with { OperationTimeout = TimeSpan.FromMilliseconds(200) });

        // The first caller has a token, so it has no default deadline and keeps the only admission.
        using CancellationTokenSource keep = new();
        Task<NativeAnswer> held = connection.SendAsync(NativeProtocol.OpGet, Get("held"), keep.Token).AsTask();

        await WaitUntilAsync(() => operations.Running == 1);

        long started = Environment.TickCount64;

        await Assert.ThrowsAnyAsync<OperationCanceledException>(async () =>
            await connection.SendAsync(NativeProtocol.OpGet, Get("waits"), CancellationToken.None));

        Assert.InRange(Environment.TickCount64 - started, 150, 5_000);

        // The caller that timed out sent nothing and left the queue.
        Assert.Equal(0, connection.WaitingForAdmission);
        Assert.Equal(1, connection.RequestsSent);

        operations.Open();
        await held;

        Assert.Equal(1, operations.Calls);
        Assert.True(connection.IsUsable);
    }

    [Fact]
    public async Task TheDefaultTimeoutCoversTheWaitForRoomInTheSendBuffer()
    {
        // A peer that never reads, so the socket write of a large request never ends.
        await using NativeScriptedPeer peer = new(maxFrameLength: 64 * 1024 * 1024);

        NativeConnectionSettings settings = Settings() with { SendBufferBytes = 1024, OperationTimeout = TimeSpan.FromMilliseconds(300) };

        using NativeConnection connection = await NativeConnection.ConnectAsync(peer.Address, settings, TestContext.Current.CancellationToken);

        NativeSetRequest large = new() { Key = "large", Value = new byte[32 * 1024 * 1024], Flags = KeyValueFlags.Set };
        NativeSetRequest medium = new() { Key = "medium", Value = new byte[2 * 1024], Flags = KeyValueFlags.Set };

        Task<NativeAnswer> blocking = connection.SendAsync(NativeProtocol.OpSet, large, CancellationToken.None).AsTask();
        Task<NativeAnswer> alone = connection.SendAsync(NativeProtocol.OpSet, medium, CancellationToken.None).AsTask();

        long started = Environment.TickCount64;

        // The buffer holds a request already, and this one does not fit beside it.
        await Assert.ThrowsAnyAsync<OperationCanceledException>(async () =>
            await connection.SendAsync(NativeProtocol.OpSet, medium, CancellationToken.None));

        Assert.InRange(Environment.TickCount64 - started, 250, 5_000);
        Assert.Equal(2, connection.RequestsSent);

        await Assert.ThrowsAnyAsync<OperationCanceledException>(async () => await blocking);
        await Assert.ThrowsAnyAsync<OperationCanceledException>(async () => await alone);
    }

    [Fact]
    public async Task ARequestAboveTheBoundButBelowTheLimitIsSent()
    {
        FakeNativeOperations operations = new();
        await using NativeTcpHost host = new(operations, NativeServerHarness.Options(maxFrameLength: 64 * 1024));
        using NativeConnection connection = await ConnectAsync(host, Settings());

        // 30,000 ASCII chars: the bound of 3 bytes for each char is above the frame limit, the exact size is below it.
        string key = new('k', 30_000);

        NativeAnswer answer = await connection.SendAsync(NativeProtocol.OpGet, Get(key), CancellationToken.None);

        Assert.Equal(Encoding.UTF8.GetBytes(key), answer.Reply.Value);
    }

    [Fact]
    public async Task ARequestWithoutATokenEndsAtTheOperationTimeout()
    {
        FakeNativeOperations operations = new();
        operations.Hold();

        await using NativeTcpHost host = new(operations, NativeServerHarness.Options());
        using NativeConnection connection = await ConnectAsync(host, Settings() with { OperationTimeout = TimeSpan.FromMilliseconds(300) });

        long started = Environment.TickCount64;

        await Assert.ThrowsAnyAsync<OperationCanceledException>(async () =>
            await connection.SendAsync(NativeProtocol.OpGet, Get("deadline"), CancellationToken.None));

        long elapsed = Environment.TickCount64 - started;

        Assert.InRange(elapsed, 250, 5_000);

        operations.Open();

        await WaitUntilAsync(() => connection.RequestsInFlight == 0 && connection.LateAnswerSlots == 0);
        Assert.True(connection.IsUsable);
    }

    [Fact]
    public async Task ARequestAboveTheFrameLimitOfTheNodeIsRefusedBeforeItIsSent()
    {
        FakeNativeOperations operations = new();
        await using NativeTcpHost host = new(operations, NativeServerHarness.Options(maxFrameLength: 64 * 1024));
        using NativeConnection connection = await ConnectAsync(host, Settings());

        Assert.Equal(64 * 1024, connection.MaxFrameLength);

        NativeSetRequest large = new() { Key = "large", Value = new byte[100 * 1024], Flags = KeyValueFlags.Set };

        Assert.Throws<NativeRequestTooLargeException>(() =>
        {
            _ = connection.SendAsync(NativeProtocol.OpSet, large, CancellationToken.None).AsTask();
        });

        Assert.Equal(0, connection.RequestsInFlight);

        NativeAnswer answer = await connection.SendAsync(NativeProtocol.OpGet, Get("still-usable"), CancellationToken.None);

        Assert.Equal("still-usable"u8.ToArray(), answer.Reply.Value);
        Assert.Equal(1, operations.Calls);
    }

    [Fact]
    public async Task ALostConnectionFailsEveryRequestInFlight()
    {
        FakeNativeOperations operations = new();
        operations.Hold();

        await using NativeTcpHost host = new(operations, NativeServerHarness.Options());
        using NativeConnection connection = await ConnectAsync(host, Settings());

        Task<NativeAnswer>[] answers = new Task<NativeAnswer>[5];

        for (int i = 0; i < answers.Length; i++)
            answers[i] = connection.SendAsync(NativeProtocol.OpGet, Get("lost/" + i), CancellationToken.None).AsTask();

        await WaitUntilAsync(() => operations.Running == 5);

        host.KillAll();

        foreach (Task<NativeAnswer> answer in answers)
            await Assert.ThrowsAnyAsync<IOException>(async () => await answer);

        Assert.True(connection.IsClosed);

        await Assert.ThrowsAsync<NativeRefusedException>(async () =>
            await connection.SendAsync(NativeProtocol.OpGet, Get("after-loss"), CancellationToken.None));

        operations.Open();
    }

    [Fact]
    public async Task TheEndpointReconnectsAfterALostConnection()
    {
        FakeNativeOperations operations = new();
        await using NativeTcpHost host = new(operations, NativeServerHarness.Options());
        using NativeEndpoint endpoint = new(Address(host), Settings(), connectionsPerEndpoint: 1);

        NativeAnswer first = await endpoint.SendAsync(NativeProtocol.OpGet, Get("before"), TestContext.Current.CancellationToken);
        Assert.Equal("before"u8.ToArray(), first.Reply.Value);

        host.KillAll();

        NativeAnswer? after = null;
        long deadline = Environment.TickCount64 + 10_000;

        while (after is null)
        {
            Assert.True(Environment.TickCount64 < deadline, "The endpoint did not reconnect within 10 s");

            try
            {
                after = await endpoint.SendAsync(NativeProtocol.OpGet, Get("after"), TestContext.Current.CancellationToken);
            }
            catch (IOException)
            {
                // The loss reached this request, or the connect backoff is still running.
                await Task.Delay(20, TestContext.Current.CancellationToken);
            }
        }

        Assert.Equal("after"u8.ToArray(), after.Value.Reply.Value);
        Assert.Equal(2, host.Accepted);
    }

    [Fact]
    public async Task GoAwayMovesNewRequestsToANewConnection()
    {
        FakeNativeOperations operations = new();
        await using NativeTcpHost host = new(operations, NativeServerHarness.Options());
        using NativeEndpoint endpoint = new(Address(host), Settings(), connectionsPerEndpoint: 1);

        await endpoint.SendAsync(NativeProtocol.OpGet, Get("before"), TestContext.Current.CancellationToken);

        host.GoAwayAll(NativeGoAwayReason.Leave);

        // Every request gets an answer: before the client reads the GoAway the node refuses the request, and the
        // endpoint sends it again on a new connection.
        for (int i = 0; i < 50; i++)
        {
            NativeAnswer answer = await endpoint.SendAsync(NativeProtocol.OpGet, Get("after/" + i), TestContext.Current.CancellationToken);

            Assert.Equal(default, answer.ErrorCode);
            Assert.Equal(Encoding.UTF8.GetBytes("after/" + i), answer.Reply.Value);
        }

        Assert.Equal(2, host.Accepted);
    }

    [Fact]
    public async Task AnErrorFrameWithCodeZeroIsNotAnAnswer()
    {
        await using NativeScriptedPeer peer = new();

        using NativeCommunication native = new(new KahunaOptions { NativeKeepAliveInterval = TimeSpan.Zero }, null, _ => peer.Endpoint);

        Task<KahunaWriteResult> write = native.TrySetKeyValue("http://127.0.0.1:1", HLCTimestamp.Zero, "zero", "value"u8.ToArray(), 0, KeyValueFlags.Set, KeyValueDurability.Persistent, CancellationToken.None);

        NativeTestFrame request = await peer.ReadFrameAsync();
        Assert.Equal(NativeProtocol.OpSet, request.Opcode);

        // Code 0 is reserved. Read as "no error", it would make a default reply, which is a successful set.
        await peer.SendAsync(NativeTestFrames.Frame(NativeProtocol.OpError, request.RequestId, new NativeError { Code = 0, Message = "" }));

        RpcException failure = await Assert.ThrowsAsync<RpcException>(async () => await write);
        Assert.Equal(StatusCode.Unavailable, failure.StatusCode);
    }

    [Fact]
    public async Task APongWithATokenTheClientDidNotSendFailsTheConnection()
    {
        await using NativeScriptedPeer peer = new();

        using NativeConnection connection = await NativeConnection.ConnectAsync(peer.Address, Settings() with
        {
            KeepAliveInterval = TimeSpan.FromMilliseconds(100),
            KeepAliveTimeout = TimeSpan.FromSeconds(5)
        }, TestContext.Current.CancellationToken);

        NativeTestFrame ping = await peer.ReadFrameAsync();
        Assert.Equal(NativeProtocol.OpPing, ping.Opcode);
        Assert.Equal(NativeDecodeResult.Ok, NativePing.TryDecode(ping.Body, out NativePing sent));

        await peer.SendAsync(NativeTestFrames.Frame(NativeProtocol.OpPong, 0, new NativePing { Token = sent.Token + 1 }));

        await WaitUntilAsync(() => connection.IsClosed);
    }

    [Fact]
    public async Task APongWithTheTokenOfThePingKeepsTheConnection()
    {
        await using NativeScriptedPeer peer = new();

        using NativeConnection connection = await NativeConnection.ConnectAsync(peer.Address, Settings() with
        {
            KeepAliveInterval = TimeSpan.FromMilliseconds(100),
            KeepAliveTimeout = TimeSpan.FromMilliseconds(300)
        }, TestContext.Current.CancellationToken);

        long until = Environment.TickCount64 + 1_000;
        int pongs = 0;

        while (Environment.TickCount64 < until)
        {
            NativeTestFrame ping = await peer.ReadFrameAsync();
            Assert.Equal(NativeProtocol.OpPing, ping.Opcode);
            Assert.Equal(NativeDecodeResult.Ok, NativePing.TryDecode(ping.Body, out NativePing sent));

            await peer.SendAsync(NativeTestFrames.Frame(NativeProtocol.OpPong, 0, sent));
            pongs++;
        }

        Assert.True(pongs >= 3, $"pongs {pongs}");
        Assert.True(connection.IsUsable);
    }

    [Fact]
    public async Task APongForAnOlderPingKeepsTheConnection()
    {
        await using NativeScriptedPeer peer = new();

        using NativeConnection connection = await NativeConnection.ConnectAsync(peer.Address, Settings() with
        {
            KeepAliveInterval = TimeSpan.FromMilliseconds(100),
            KeepAliveTimeout = TimeSpan.FromSeconds(5)
        }, TestContext.Current.CancellationToken);

        NativeTestFrame first = await peer.ReadFrameAsync();
        Assert.Equal(NativeProtocol.OpPing, first.Opcode);
        Assert.Equal(NativeDecodeResult.Ok, NativePing.TryDecode(first.Body, out NativePing firstPing));

        // A whole frame of another kind answers the first Ping, so the client sends the next one later.
        await peer.SendAsync(NativeTestFrames.Frame(NativeProtocol.OpPing, 0, new NativePing { Token = 77 }));

        NativeTestFrame pong = await peer.ReadFrameAsync();
        Assert.Equal(NativeProtocol.OpPong, pong.Opcode);

        NativeTestFrame second = await peer.ReadFrameAsync();
        Assert.Equal(NativeProtocol.OpPing, second.Opcode);
        Assert.Equal(NativeDecodeResult.Ok, NativePing.TryDecode(second.Body, out NativePing secondPing));
        Assert.True(secondPing.Token > firstPing.Token);

        await peer.SendAsync(NativeTestFrames.Frame(NativeProtocol.OpPong, 0, firstPing));
        await peer.SendAsync(NativeTestFrames.Frame(NativeProtocol.OpPong, 0, secondPing));

        await Task.Delay(200, TestContext.Current.CancellationToken);

        Assert.True(connection.IsUsable);
    }

    [Fact]
    public async Task PartOfAFrameDoesNotAnswerAPing()
    {
        await using NativeScriptedPeer peer = new();

        using NativeConnection connection = await NativeConnection.ConnectAsync(peer.Address, Settings() with
        {
            KeepAliveInterval = TimeSpan.FromMilliseconds(100),
            KeepAliveTimeout = TimeSpan.FromMilliseconds(300)
        }, TestContext.Current.CancellationToken);

        NativeTestFrame ping = await peer.ReadFrameAsync();
        Assert.Equal(NativeProtocol.OpPing, ping.Opcode);

        // The first bytes of a frame, and never the rest.
        await peer.SendAsync(NativeTestFrames.Frame(NativeProtocol.OpPong, 0, new NativePing { Token = 1 })[..5]);

        await WaitUntilAsync(() => connection.IsClosed);
    }

    [Fact]
    public async Task PingsThatTheConnectionCannotAnswerFailItAtTheControlAllowance()
    {
        await using NativeScriptedPeer peer = new(maxFrameLength: 64 * 1024 * 1024);

        using NativeConnection connection = await NativeConnection.ConnectAsync(peer.Address, Settings(), TestContext.Current.CancellationToken);

        // The peer reads nothing, so this write never ends and no Pong can leave.
        NativeSetRequest large = new() { Key = "large", Value = new byte[32 * 1024 * 1024], Flags = KeyValueFlags.Set };
        Task<NativeAnswer> blocking = connection.SendAsync(NativeProtocol.OpSet, large, CancellationToken.None).AsTask();

        await Task.Delay(200, TestContext.Current.CancellationToken);

        byte[] pings = new byte[400 * (NativeProtocol.HeaderLength + NativePing.EncodedLength)];
        int offset = 0;

        for (int i = 0; i < 400; i++)
        {
            byte[] frame = NativeTestFrames.Frame(NativeProtocol.OpPing, 0, new NativePing { Token = (ulong)i + 1 });
            frame.CopyTo(pings, offset);
            offset += frame.Length;
        }

        await peer.SendAsync(pings);

        await WaitUntilAsync(() => connection.IsClosed);
        await Assert.ThrowsAnyAsync<IOException>(async () => await blocking);
    }

    [Fact]
    public async Task AGoAwayForALeaveMovesTheNodeToTheEndpointItAdvertisesNow()
    {
        FakeNativeOperations operations = new();
        await using NativeTcpHost first = new(operations, NativeServerHarness.Options());
        await using NativeTcpHost second = new(operations, NativeServerHarness.Options());

        // Nothing listens on this gRPC URL, so a request that fell back to gRPC would fail.
        const string url = "http://127.0.0.1:1";
        string advertised = first.Endpoint;

        using NativeCommunication native = new(new KahunaOptions { NativeKeepAliveInterval = TimeSpan.Zero }, null, _ => Volatile.Read(ref advertised));

        (bool found, _, _, _, _) = await native.TryGetKeyValue(url, HLCTimestamp.Zero, "before", -1, HLCTimestamp.Zero, KeyValueDurability.Ephemeral, TestContext.Current.CancellationToken);
        Assert.True(found);
        Assert.Equal(1, first.Accepted);

        // The node moved, then the old address said it leaves. The client closes the drained connection.
        Volatile.Write(ref advertised, second.Endpoint);
        first.GoAwayAll(NativeGoAwayReason.Leave);

        await WaitUntilAsync(() => first.Open == 0);

        for (int i = 0; i < 10; i++)
        {
            (found, _, _, _, _) = await native.TryGetKeyValue(url, HLCTimestamp.Zero, "after/" + i, -1, HLCTimestamp.Zero, KeyValueDurability.Ephemeral, TestContext.Current.CancellationToken);
            Assert.True(found);
        }

        Assert.Equal(1, first.Accepted);
        Assert.Equal(1, second.Accepted);

        NativeNodeReport report = Assert.Single(native.GetNodeReports());
        Assert.Equal(second.Endpoint, report.NativeEndpoint);
        Assert.Equal(11, report.NativeRequests);
        Assert.Equal(0, report.GrpcFallbackRequests);
    }

    [Fact]
    public async Task ANodeThatLeavesAndRemovesItsNativeEndpointIsServedOverGrpc()
    {
        FakeNativeOperations operations = new();
        await using NativeTcpHost host = new(operations, NativeServerHarness.Options());

        // Nothing listens on this gRPC URL, so the request that falls back to gRPC fails, after the count.
        const string url = "http://127.0.0.1:1";
        string advertised = host.Endpoint;

        using NativeCommunication native = new(new KahunaOptions { NativeKeepAliveInterval = TimeSpan.Zero }, null, _ => Volatile.Read(ref advertised));

        (bool found, _, _, _, _) = await native.TryGetKeyValue(url, HLCTimestamp.Zero, "before", -1, HLCTimestamp.Zero, KeyValueDurability.Ephemeral, TestContext.Current.CancellationToken);
        Assert.True(found);

        Volatile.Write(ref advertised, "");
        host.GoAwayAll(NativeGoAwayReason.Leave);

        await WaitUntilAsync(() => host.Open == 0);

        await Assert.ThrowsAsync<RpcException>(() =>
            native.TryGetKeyValue(url, HLCTimestamp.Zero, "after", -1, HLCTimestamp.Zero, KeyValueDurability.Ephemeral, TestContext.Current.CancellationToken));

        NativeNodeReport report = Assert.Single(native.GetNodeReports());
        Assert.Null(report.NativeEndpoint);
        Assert.Equal(1, report.NativeRequests);
        Assert.True(report.GrpcFallbackRequests >= 1, $"fallbacks {report.GrpcFallbackRequests}");
        Assert.Equal(1, host.Accepted);
    }

    [Fact]
    public async Task AnIdleGoAwayReconnectsToTheSameEndpointWithoutACheck()
    {
        FakeNativeOperations operations = new();
        await using NativeTcpHost host = new(operations, NativeServerHarness.Options());

        const string url = "http://127.0.0.1:1";
        int resolutions = 0;

        using NativeCommunication native = new(new KahunaOptions { NativeKeepAliveInterval = TimeSpan.Zero }, null, _ =>
        {
            Interlocked.Increment(ref resolutions);
            return host.Endpoint;
        });

        (bool found, _, _, _, _) = await native.TryGetKeyValue(url, HLCTimestamp.Zero, "before", -1, HLCTimestamp.Zero, KeyValueDurability.Ephemeral, TestContext.Current.CancellationToken);
        Assert.True(found);

        host.GoAwayAll(NativeGoAwayReason.Idle);

        await WaitUntilAsync(() => host.Open == 0);

        (found, _, _, _, _) = await native.TryGetKeyValue(url, HLCTimestamp.Zero, "after", -1, HLCTimestamp.Zero, KeyValueDurability.Ephemeral, TestContext.Current.CancellationToken);
        Assert.True(found);

        Assert.Equal(1, Volatile.Read(ref resolutions));
        Assert.Equal(2, host.Accepted);
    }

    [Fact]
    public async Task ARepeatedConnectFailureMakesTheNodeAskForItsEndpointAgain()
    {
        FakeNativeOperations operations = new();
        await using NativeTcpHost host = new(operations, NativeServerHarness.Options());

        const string url = "http://127.0.0.1:1";

        // A port that refuses connections until the resolver gives the real one.
        using TcpListener closedListener = new(IPAddress.Loopback, 0);
        closedListener.Start();
        string closedEndpoint = "tcp://127.0.0.1:" + ((IPEndPoint)closedListener.LocalEndpoint).Port;
        closedListener.Stop();

        string advertised = closedEndpoint;
        int resolutions = 0;

        using NativeCommunication native = new(new KahunaOptions { NativeKeepAliveInterval = TimeSpan.Zero }, null, _ =>
        {
            Interlocked.Increment(ref resolutions);
            return Volatile.Read(ref advertised);
        });

        Volatile.Write(ref advertised, closedEndpoint);

        bool found = false;
        long deadline = Environment.TickCount64 + 10_000;

        while (!found)
        {
            Assert.True(Environment.TickCount64 < deadline, "The node did not move to its new endpoint within 10 s");

            if (Volatile.Read(ref resolutions) == 1)
                Volatile.Write(ref advertised, host.Endpoint);

            try
            {
                (found, _, _, _, _) = await native.TryGetKeyValue(url, HLCTimestamp.Zero, "moved", -1, HLCTimestamp.Zero, KeyValueDurability.Ephemeral, TestContext.Current.CancellationToken);
            }
            catch (RpcException)
            {
                // The old endpoint refuses connections until the check gives the new one.
                await Task.Delay(20, TestContext.Current.CancellationToken);
            }
        }

        Assert.True(Volatile.Read(ref resolutions) >= 2);
        Assert.Equal(1, host.Accepted);
    }

    [Fact]
    public async Task AnEndpointDisposedDuringItsConnectClosesTheConnection()
    {
        FakeNativeOperations operations = new();
        await using NativeTcpHost host = new(operations, NativeServerHarness.Options());

        for (int i = 0; i < 20; i++)
        {
            NativeEndpoint endpoint = new(Address(host), Settings(), connectionsPerEndpoint: 1);

            Task<NativeAnswer> send = endpoint.SendAsync(NativeProtocol.OpGet, Get("disposed/" + i), CancellationToken.None).AsTask();

            endpoint.Dispose();

            try
            {
                await send;
            }
            catch (Exception ex) when (ex is IOException or ObjectDisposedException)
            {
                // The disposal came before the answer.
            }

            Assert.Equal(0, endpoint.OpenConnections);
        }

        // Every connection the endpoints opened is closed, so the host sees each of them end.
        await WaitUntilAsync(() => host.Open == 0);
    }

    [Fact]
    public async Task ATransportDisposedDuringDiscoveryOpensNoConnection()
    {
        FakeNativeOperations operations = new();
        await using NativeTcpHost host = new(operations, NativeServerHarness.Options());

        using ManualResetEventSlim release = new();

        NativeCommunication native = new(new KahunaOptions { NativeKeepAliveInterval = TimeSpan.Zero }, null, _ =>
        {
            release.Wait(TimeSpan.FromSeconds(10));
            return host.Endpoint;
        }) { RequireNativeEndpoint = true };

        Task<(bool, byte[]?, long, HLCTimestamp, int)> read = native.TryGetKeyValue("http://127.0.0.1:1", HLCTimestamp.Zero, "key", -1, HLCTimestamp.Zero, KeyValueDurability.Ephemeral, CancellationToken.None);

        native.Dispose();
        release.Set();

        await Assert.ThrowsAnyAsync<Exception>(async () => await read);

        Assert.Equal(0, host.Accepted);
    }

    [Fact]
    public async Task AClientLeavesOpenATransportItWasGiven()
    {
        FakeNativeOperations operations = new();
        await using NativeTcpHost host = new(operations, NativeServerHarness.Options());

        NativeCommunication native = new(new KahunaOptions { NativeKeepAliveInterval = TimeSpan.Zero }, null, _ => host.Endpoint);

        // A transport passed to the client belongs to the caller: the client leaves it open.
        KahunaClient borrowing = new("http://127.0.0.1:1", communication: native);

        await native.TryGetKeyValue("http://127.0.0.1:1", HLCTimestamp.Zero, "key", -1, HLCTimestamp.Zero, KeyValueDurability.Ephemeral, TestContext.Current.CancellationToken);
        Assert.Equal(1, host.Open);

        borrowing.Dispose();
        await Task.Delay(100, TestContext.Current.CancellationToken);
        Assert.Equal(1, host.Open);

        native.Dispose();
        await WaitUntilAsync(() => host.Open == 0);
    }

    [Fact]
    public async Task ANodeThatStopsAnsweringIsDetectedByTheKeepalive()
    {
        using TcpListener listener = new(IPAddress.Loopback, 0);
        listener.Start();

        int port = ((IPEndPoint)listener.LocalEndpoint).Port;

        // A peer that completes the handshake and then never reads or writes again.
        Task<Socket> peer = Task.Run(async () =>
        {
            Socket socket = await listener.AcceptSocketAsync(TestContext.Current.CancellationToken);

            byte[] preface = new byte[NativeProtocol.PrefaceLength];
            int read = 0;

            while (read < preface.Length)
                read += await socket.ReceiveAsync(preface.AsMemory(read), SocketFlags.None, TestContext.Current.CancellationToken);

            await socket.SendAsync(NativeTestFrames.Preface(), SocketFlags.None, TestContext.Current.CancellationToken);
            await socket.SendAsync(NativeTestFrames.Frame(NativeProtocol.OpSettings, 0, new NativeSettings { MaxFrameLength = 1024 * 1024, MaxRequestsInFlight = 16 }), SocketFlags.None, TestContext.Current.CancellationToken);

            return socket;
        }, TestContext.Current.CancellationToken);

        Assert.True(NativeEndpointAddress.TryParse("tcp://127.0.0.1:" + port, defaultTls: true, out NativeEndpointAddress? address));

        NativeConnectionSettings settings = Settings() with
        {
            KeepAliveInterval = TimeSpan.FromMilliseconds(100),
            KeepAliveTimeout = TimeSpan.FromMilliseconds(200)
        };

        using NativeConnection connection = await NativeConnection.ConnectAsync(address!, settings, TestContext.Current.CancellationToken);
        using Socket silent = await peer;

        Task<NativeAnswer> pending = connection.SendAsync(NativeProtocol.OpGet, Get("silent"), CancellationToken.None).AsTask();

        await WaitUntilAsync(() => connection.IsClosed);
        await Assert.ThrowsAnyAsync<IOException>(async () => await pending);
    }

    [Fact]
    public async Task AnUnknownNodeVersionFailsTheConnect()
    {
        using TcpListener listener = new(IPAddress.Loopback, 0);
        listener.Start();

        int port = ((IPEndPoint)listener.LocalEndpoint).Port;

        Task peer = Task.Run(async () =>
        {
            using Socket socket = await listener.AcceptSocketAsync(TestContext.Current.CancellationToken);

            byte[] preface = new byte[NativeProtocol.PrefaceLength];
            int read = 0;

            while (read < preface.Length)
                read += await socket.ReceiveAsync(preface.AsMemory(read), SocketFlags.None, TestContext.Current.CancellationToken);

            await socket.SendAsync(NativeTestFrames.Preface(version: 9), SocketFlags.None, TestContext.Current.CancellationToken);
        }, TestContext.Current.CancellationToken);

        Assert.True(NativeEndpointAddress.TryParse("tcp://127.0.0.1:" + port, defaultTls: true, out NativeEndpointAddress? address));

        await Assert.ThrowsAnyAsync<IOException>(() => NativeConnection.ConnectAsync(address!, Settings(), TestContext.Current.CancellationToken));

        await peer;
    }

    [Theory]
    [InlineData("tls://node1:8090", true, "node1", 8090, true)]
    [InlineData("tcp://node1:8090", true, "node1", 8090, false)]
    [InlineData("node1:8090", true, "node1", 8090, true)]
    [InlineData("node1:8090", false, "node1", 8090, false)]
    [InlineData("tcp://[::1]:8090", true, "::1", 8090, false)]
    [InlineData("https://node1:8090", true, null, 0, false)]
    [InlineData("node1", true, null, 0, false)]
    [InlineData("node1:0", true, null, 0, false)]
    [InlineData("node1:70000", true, null, 0, false)]
    [InlineData("", true, null, 0, false)]
    public void EndpointAddressesParse(string value, bool defaultTls, string? host, int port, bool tls)
    {
        bool parsed = NativeEndpointAddress.TryParse(value, defaultTls, out NativeEndpointAddress? address);

        if (host is null)
        {
            Assert.False(parsed);
            return;
        }

        Assert.True(parsed);
        Assert.Equal(new NativeEndpointAddress(host, port, tls), address);
    }

    [Fact]
    public void TheConnectBackoffDoublesUpToItsCeiling()
    {
        for (int i = 0; i < 100; i++)
        {
            Assert.InRange(NativeEndpoint.Backoff(1).TotalMilliseconds, 40, 60);
            Assert.InRange(NativeEndpoint.Backoff(2).TotalMilliseconds, 80, 120);
            Assert.InRange(NativeEndpoint.Backoff(30).TotalMilliseconds, 4_000, 6_000);
        }
    }

    private static async Task WaitUntilAsync(Func<bool> condition)
    {
        long deadline = Environment.TickCount64 + 10_000;

        while (!condition())
        {
            Assert.True(Environment.TickCount64 < deadline, "The condition did not hold within 10 s");
            await Task.Delay(10, TestContext.Current.CancellationToken);
        }
    }
}
