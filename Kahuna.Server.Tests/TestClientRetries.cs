/**
 * This file is part of Kahuna
 *
 * For the full copyright and license information, please view the LICENSE.txt
 * file that was distributed with this source code.
 */

using System.Diagnostics;
using System.Net;
using System.Net.Sockets;
using System.Text;
using Grpc.Core;
using Kahuna.Client;
using Kahuna.Client.Communication;
using Kahuna.Shared.KeyValue;
using Kahuna.Shared.Locks;
using Kahuna.Shared.Sequences;
using Kommander.Time;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Logging.Abstractions;

namespace Kahuna.Server.Tests;

/// <summary>
/// The client repeats an operation when a node is down or asks for a retry, and only when a second run is safe.
/// </summary>
public sealed class TestClientRetries
{
    private static readonly string[] Nodes = ["http://node-1", "http://node-2", "http://node-3"];

    private static CancellationToken Token => TestContext.Current.CancellationToken;

    private static RpcException NotSent() =>
        new(new(StatusCode.Unavailable, "refused", new HttpRequestException(HttpRequestError.ConnectionError, "refused", new SocketException((int)SocketError.ConnectionRefused))));

    private static RpcException Unknown() =>
        new(new(StatusCode.Unavailable, "reset", new IOException("reset")));

    private static KahunaException Refused() => new("Retries exhausted.", KeyValueResponseType.MustRetry);

    /// <summary>A client whose transport is <paramref name="answer"/>, called with the method, the endpoint and the
    /// number of the attempt.</summary>
    private static (KahunaClient Client, List<string> Attempts) Scripted(Func<string, string, int, object?> answer, KahunaOptions? options = null, string[]? nodes = null)
    {
        List<string> attempts = [];

        IKahunaCommunication transport = ScriptedCommunication.Create((method, args) =>
        {
            string url = (string)args![0]!;
            int attempt;

            lock (attempts)
            {
                attempts.Add(url);
                attempt = attempts.Count;
            }

            return answer(method.Name, url, attempt);
        });

        return (new(nodes ?? Nodes, communication: transport, options: options ?? new()), attempts);
    }

    private static Task<(bool, byte[]?, long, HLCTimestamp, int)> Found() =>
        Task.FromResult<(bool, byte[]?, long, HLCTimestamp, int)>((true, "v"u8.ToArray(), 1, HLCTimestamp.Zero, 0));

    private static Task<(bool, byte[]?, long, HLCTimestamp, int)> GetFails(Exception ex) =>
        Task.FromException<(bool, byte[]?, long, HLCTimestamp, int)>(ex);

    private static Task<KahunaWriteResult> Written() => Task.FromResult(new KahunaWriteResult(true, 1, 0, null));

    private static Task<KahunaWriteResult> WriteFails(Exception ex) => Task.FromException<KahunaWriteResult>(ex);

    [Fact]
    public async Task ReadWithAnUnknownResultGoesToAnotherNode()
    {
        (KahunaClient client, List<string> attempts) = Scripted((_, _, attempt) => attempt < 3 ? GetFails(Unknown()) : Found());

        Assert.True((await client.GetKeyValue("key", cancellationToken: Token)).Success);
        Assert.Equal(3, attempts.Distinct().Count());
    }

    [Fact]
    public async Task WriteThatWasNotSentGoesToAnotherNode()
    {
        (KahunaClient client, List<string> attempts) = Scripted((_, _, attempt) => attempt < 3 ? WriteFails(NotSent()) : Written());

        Assert.True((await client.SetKeyValue("key", "value", cancellationToken: Token)).Success);
        Assert.Equal(3, attempts.Distinct().Count());
    }

    [Fact]
    public async Task WriteWithAnUnknownResultIsNotRepeated()
    {
        (KahunaClient client, List<string> attempts) = Scripted((_, _, _) => WriteFails(Unknown()));

        await Assert.ThrowsAsync<RpcException>(() => client.SetKeyValue("key", "value", cancellationToken: Token));
        Assert.Single(attempts);
    }

    [Fact]
    public async Task NextOperationAvoidsTheFailedNode()
    {
        const string dead = "http://node-2";
        (KahunaClient client, List<string> attempts) = Scripted((_, url, _) => url == dead ? GetFails(NotSent()) : Found(), new() { Routing = Kahuna.Client.Routing.KahunaRoutingMode.RoundRobin });

        for (int i = 0; i < 12; i++)
            Assert.True((await client.GetKeyValue("key", cancellationToken: Token)).Success);

        Assert.Single(attempts, url => url == dead);
    }

    [Fact]
    public async Task FailedNodeIsUsedAgainAfterItsCooldown()
    {
        const string node = "http://node-2";
        bool down = true;
        KahunaOptions options = new() { Routing = Kahuna.Client.Routing.KahunaRoutingMode.RoundRobin, RoutingEndpointCooldown = TimeSpan.FromMilliseconds(50) };
        (KahunaClient client, List<string> attempts) = Scripted((_, url, _) => down && url == node ? GetFails(NotSent()) : Found(), options);

        for (int i = 0; i < 3; i++)
            await client.GetKeyValue("key", cancellationToken: Token);

        down = false;
        await Task.Delay(100, Token);
        attempts.Clear();

        for (int i = 0; i < 3; i++)
            await client.GetKeyValue("key", cancellationToken: Token);

        Assert.Contains(node, attempts);
    }

    [Fact]
    public async Task ElectionLongerThanTheAttemptsOfTheTransportIsWaitedOut()
    {
        Stopwatch election = Stopwatch.StartNew();
        (KahunaClient client, _) = Scripted((_, _, _) => election.ElapsedMilliseconds < 1500 ? WriteFails(Refused()) : Written());

        Assert.True((await client.SetKeyValue("key", "value", cancellationToken: Token)).Success);
    }

    [Fact]
    public async Task RefusalReachesTheCallerWhenTheTimeEnds()
    {
        (KahunaClient client, List<string> attempts) = Scripted((_, _, _) => WriteFails(Refused()), new() { RetryTimeout = TimeSpan.FromMilliseconds(300) });

        Stopwatch elapsed = Stopwatch.StartNew();
        KahunaException error = await Assert.ThrowsAsync<KahunaException>(() => client.SetKeyValue("key", "value", cancellationToken: Token));

        Assert.Equal(KeyValueResponseType.MustRetry, error.KeyValueErrorCode);
        Assert.InRange(elapsed.ElapsedMilliseconds, 250, 5000);
        Assert.True(attempts.Count > 2);
    }

    [Fact]
    public async Task ZeroTimeoutTriesEachNodeOnceAndDoesNotWait()
    {
        KahunaOptions options = new() { RetryTimeout = TimeSpan.Zero };
        (KahunaClient refused, List<string> refusedAttempts) = Scripted((_, _, _) => WriteFails(Refused()), options);
        (KahunaClient down, List<string> downAttempts) = Scripted((_, _, _) => WriteFails(NotSent()), options);

        await Assert.ThrowsAsync<KahunaException>(() => refused.SetKeyValue("key", "value", cancellationToken: Token));
        await Assert.ThrowsAsync<RpcException>(() => down.SetKeyValue("key", "value", cancellationToken: Token));

        Assert.Single(refusedAttempts);
        Assert.Equal(3, downAttempts.Count);
        Assert.Equal(3, downAttempts.Distinct().Count());
    }

    [Fact]
    public async Task SingleNodeThatRestartsIsWaitedFor()
    {
        Stopwatch restart = Stopwatch.StartNew();
        (KahunaClient client, _) = Scripted((_, _, _) => restart.ElapsedMilliseconds < 500 ? WriteFails(NotSent()) : Written(), nodes: ["http://node-1"]);

        Assert.True((await client.SetKeyValue("key", "value", cancellationToken: Token)).Success);
    }

    [Fact]
    public async Task CancellationEndsTheRepeats()
    {
        using CancellationTokenSource stop = CancellationTokenSource.CreateLinkedTokenSource(Token);
        stop.CancelAfter(200);
        (KahunaClient client, _) = Scripted((_, _, _) => WriteFails(Refused()));

        Stopwatch elapsed = Stopwatch.StartNew();
        await Assert.ThrowsAnyAsync<Exception>(() => client.SetKeyValue("key", "value", cancellationToken: stop.Token));
        Assert.True(elapsed.ElapsedMilliseconds < 5000);
    }

    [Fact]
    public async Task ApplicationErrorIsNotRepeated()
    {
        (KahunaClient client, List<string> attempts) = Scripted((_, _, _) => WriteFails(new KahunaException("bad", KeyValueResponseType.InvalidInput)));

        await Assert.ThrowsAsync<KahunaException>(() => client.SetKeyValue("key", "value", cancellationToken: Token));
        Assert.Single(attempts);
    }

    [Fact]
    public async Task LockKeepsItsOwnerWhenItIsRepeated()
    {
        List<byte[]> owners = [];
        IKahunaCommunication transport = ScriptedCommunication.Create((method, args) =>
        {
            if (method.Name == nameof(IKahunaCommunication.TryUnlock))
                return Task.FromResult(true);

            owners.Add((byte[])args![2]!);

            return owners.Count == 1
                ? Task.FromException<(KahunaLockAcquireResult, long, string?)>(Unknown())
                : Task.FromResult<(KahunaLockAcquireResult, long, string?)>((KahunaLockAcquireResult.Success, 7, null));
        });

        KahunaClient client = new(Nodes, communication: transport);
        await using KahunaLock granted = await client.GetOrCreateLock("resource", TimeSpan.FromSeconds(5), cancellationToken: Token);

        Assert.True(granted.IsAcquired);
        Assert.Equal(2, owners.Count);
        Assert.Equal(owners[0], owners[1]);
    }

    [Fact]
    public async Task SequenceAllocationIsRepeatedAfterARefusal()
    {
        (KahunaClient client, List<string> attempts) = Scripted((_, _, attempt) => Task.FromResult<(SequenceResponseType, SequenceAllocation, int)>(
            attempt == 1 ? (SequenceResponseType.MustRetry, default, 0) : (SequenceResponseType.Success, new("orders", 5, 5, 1, 1), 0)));

        Assert.Equal(5, await client.NextSequenceValue("orders", cancellationToken: Token));
        Assert.Equal(2, attempts.Count);
    }

    [Fact]
    public async Task SequenceUpdateIsNotRepeatedAfterARefusal()
    {
        (KahunaClient client, List<string> attempts) = Scripted((_, _, _) => Task.FromResult<(SequenceResponseType, long, int)>((SequenceResponseType.MustRetry, 0, 0)));

        KahunaException error = await Assert.ThrowsAsync<KahunaException>(() => client.UpdateSequence("orders", new SequenceUpdate { CurrentValue = 1 }, cancellationToken: Token));

        Assert.Equal(SequenceResponseType.MustRetry, error.SequenceErrorCode);
        Assert.Single(attempts);
    }

    [Fact]
    public async Task ManyKeyWriteSendsAgainOnlyTheRefusedItems()
    {
        List<string[]> batches = [];
        IKahunaCommunication transport = ScriptedCommunication.Create((_, args) =>
        {
            KahunaSetKeyValueRequestItem[] items = [.. (IEnumerable<KahunaSetKeyValueRequestItem>)args![1]!];
            batches.Add([.. items.Select(item => item.Key!)]);

            List<KahunaSetKeyValueResponseItem> answers = [.. items.Select(item => new KahunaSetKeyValueResponseItem
            {
                Key = item.Key,
                Durability = item.Durability,
                Type = item.Key == "b" && batches.Count < 3 ? KeyValueResponseType.MustRetry : KeyValueResponseType.Set
            })];

            return Task.FromResult((answers, 1));
        });

        KahunaClient client = new(Nodes, communication: transport);
        List<KahunaKeyValue> results = await client.SetManyKeyValues(
            "abc".Select(key => new KahunaSetKeyValueRequestItem { Key = key.ToString(), Value = [1], Durability = KeyValueDurability.Persistent }), Token);

        Assert.Equal([["a", "b", "c"], ["b"], ["b"]], batches);
        Assert.Equal(["a", "b", "c"], results.Select(result => result.Key).Order());
        Assert.All(results, result => Assert.True(result.Success));
    }

    [Fact]
    public async Task ScanDoesNotRestartAfterItReturnedAnItem()
    {
        int opened = 0;

        async IAsyncEnumerable<KeyValueGetByBucketItem> Scan()
        {
            int attempt = ++opened;
            await Task.Yield();

            if (attempt == 1)
                throw Unknown();

            yield return new() { Key = "a" };
            throw Unknown();
        }

        IKahunaCommunication transport = ScriptedCommunication.Create((_, _) => Scan());
        RetryingKahunaCommunication retrying = new(transport, new(Nodes, TimeSpan.FromSeconds(5)), TimeSpan.FromSeconds(5));
        List<string?> keys = [];

        await Assert.ThrowsAsync<RpcException>(async () =>
        {
            await foreach (KeyValueGetByBucketItem item in retrying.ScanByRange(Nodes[0], HLCTimestamp.Zero, "", null, true, null, false, 10, HLCTimestamp.Zero, KeyValueDurability.Persistent, Token))
                keys.Add(item.Key);
        });

        Assert.Equal(["a"], keys);
        Assert.Equal(2, opened);
    }

    [Theory]
    [InlineData(false, 2)]
    [InlineData(true, 1)]
    public async Task TransactionRunsAgainOnlyWhenItsCommitWasNotSent(bool failsAtCommit, int runs)
    {
        int calls = 0;
        IKahunaCommunication transport = ScriptedCommunication.Create((method, args) => method.Name switch
        {
            nameof(IKahunaCommunication.StartTransactionSession) => Task.FromResult(((string)args![0]!, new HLCTimestamp(1, 1, 0))),
            nameof(IKahunaCommunication.TrySetKeyValue) => !failsAtCommit && calls == 1 ? WriteFails(Unknown()) : Written(),
            nameof(IKahunaCommunication.CommitTransactionSession) => failsAtCommit
                ? Task.FromException<(bool, string?, HLCTimestamp)>(Unknown())
                : Task.FromResult<(bool, string?, HLCTimestamp)>((true, null, HLCTimestamp.Zero)),
            _ => Task.FromResult(true)
        });

        KahunaClient client = new(Nodes, communication: transport);

        Task Run() => client.RetryableTransaction(new() { Timeout = 1000 }, async (session, ct) =>
        {
            calls++;
            await session.SetKeyValue("key", Encoding.UTF8.GetBytes("value"), cancellationToken: ct);
            await session.Commit(ct);
        }, Token);

        if (failsAtCommit)
            await Assert.ThrowsAsync<RpcException>(Run);
        else
            await Run();

        Assert.Equal(runs, calls);
    }

    /// <summary>A real node behind each transport, with a second endpoint where nothing listens.</summary>
    [Theory]
    [InlineData("grpc")]
    [InlineData("native")]
    [InlineData("rest")]
    public async Task EveryCallSucceedsWhenOneEndpointIsDown(string transport)
    {
        using ILoggerFactory loggerFactory = NullLoggerFactory.Instance;
        await using KahunaTestHost host = await KahunaTestHost.StartAsync(loggerFactory, Token, nativeListener: transport == "native");

        // No cooldown, so half of the calls start at the endpoint that is down.
        KahunaOptions options = new()
        {
            Routing = Kahuna.Client.Routing.KahunaRoutingMode.RoundRobin,
            RoutingEndpointCooldown = TimeSpan.Zero,
            Transport = transport == "native" ? KahunaTransport.Native : KahunaTransport.Grpc
        };
        string[] urls = [$"http://127.0.0.1:{DeadPort()}", transport == "rest" ? host.RestUrl : host.GrpcUrl];

        using KahunaClient client = new(urls, communication: transport == "rest" ? new RestCommunication(null, options) : null, options: options);

        Stopwatch elapsed = Stopwatch.StartNew();

        for (int i = 0; i < 4; i++)
        {
            string key = $"key-{transport}-{i}";

            Assert.True((await client.SetKeyValue(key, "value", cancellationToken: Token)).Success);
            Assert.Equal("value", (await client.GetKeyValue(key, cancellationToken: Token)).ValueAsString());
            await client.ExecuteKeyValueTransactionScript($"SET `{key}` 'other'", cancellationToken: Token);
        }

        if (transport != "rest")
        {
            await client.CreateSequence($"orders-{transport}", cancellationToken: Token);

            for (int i = 0; i < 4; i++)
                Assert.Equal(i + 1, await client.NextSequenceValue($"orders-{transport}", cancellationToken: Token));

            for (int i = 0; i < 4; i++)
            {
                await using KahunaLock granted = await client.GetOrCreateLock($"lock-{transport}-{i}", TimeSpan.FromSeconds(5), cancellationToken: Token);
                Assert.True(granted.IsAcquired);
            }
        }

        Assert.True(elapsed.Elapsed < TimeSpan.FromSeconds(10), $"The calls took {elapsed.Elapsed}");
    }

    [Fact]
    public async Task ConcurrentWritesSucceedWhenTwoEndpointsAreDown()
    {
        using ILoggerFactory loggerFactory = NullLoggerFactory.Instance;
        await using KahunaTestHost host = await KahunaTestHost.StartAsync(loggerFactory, Token);

        // No cooldown: every request can meet a connection that another request is closing.
        KahunaOptions options = new() { Routing = Kahuna.Client.Routing.KahunaRoutingMode.RoundRobin, RoutingEndpointCooldown = TimeSpan.Zero };
        using KahunaClient client = new([$"http://127.0.0.1:{DeadPort()}", host.GrpcUrl, $"http://127.0.0.1:{DeadPort()}"], options: options);

        await Parallel.ForEachAsync(Enumerable.Range(0, 600), new ParallelOptions { MaxDegreeOfParallelism = 32, CancellationToken = Token }, async (i, ct) =>
            Assert.True((await client.SetKeyValue($"many-{i}", "value", cancellationToken: ct)).Success));

        // Each key was written once: a write that ran twice would have a later revision.
        for (int i = 0; i < 600; i++)
            Assert.Equal(0, (await client.GetKeyValue($"many-{i}", cancellationToken: Token)).Revision);
    }

    private static int DeadPort()
    {
        using TcpListener listener = new(IPAddress.Loopback, 0);
        listener.Start();
        return ((IPEndPoint)listener.LocalEndpoint).Port;
    }
}
