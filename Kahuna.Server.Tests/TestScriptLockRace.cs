using System.Diagnostics;
using System.Reflection;
using System.Text;

using Kahuna.Client;
using Kahuna.Client.Communication;
using Kahuna.Client.RateLimiting;
using Kahuna.Server.KeyValues.Transactions;
using Kahuna.Server.KeyValues.Transactions.Data;
using Kahuna.Shared.KeyValue;

using Kommander.Time;

using Microsoft.Extensions.Logging;

namespace Kahuna.Server.Tests;

/// <summary>
/// A script takes its locks before its first statement. When another transaction holds one of them, the script did
/// nothing yet, so it answers <see cref="KeyValueResponseType.MustRetry"/> with the lock as the reason, and the client
/// runs it again. A script that ends by its own decision still answers <see cref="KeyValueResponseType.Aborted"/>, and
/// the client runs it one time only.
/// </summary>
public sealed class TestScriptLockRace
{
    private const int Callers = 40;

    private const int Limit = 10;

    private static readonly HLCTimestamp Holder = new(0, 100, 0);

    private readonly ILoggerFactory loggerFactory;

    public TestScriptLockRace(ITestOutputHelper outputHelper)
    {
        loggerFactory = TestLogFactory.Create(outputHelper, quietKommander: true);
    }

    private static CancellationToken Token => TestContext.Current.CancellationToken;

    private static string OneKeyLimiter(string get, string set) =>
        $"""
        LET used = {get} @count
        IF used == null THEN
          LET used = 0
        END
        IF to_int(used) >= {Limit} THEN
          RETURN "refused"
        END
        {set} @count to_int(used) + 1 EX 60000
        RETURN "accepted"
        """;

    private static string TwoKeyLimiter(string getLimit) =>
        $"""
        LET limit = {getLimit} @limit
        IF limit == null THEN
          LET limit = {Limit}
        END
        LET used = EGET @count
        IF used == null THEN
          LET used = 0
        END
        IF to_int(used) >= to_int(limit) THEN
          RETURN "refused"
        END
        ESET @count to_int(used) + 1 EX 60000
        RETURN "accepted"
        """;

    private static string LimiterScript(string keys) => keys switch
    {
        "one ephemeral" => OneKeyLimiter("EGET", "ESET"),
        "one persistent" => OneKeyLimiter("GET", "SET"),
        "persistent and ephemeral" => TwoKeyLimiter("GET"),
        "two ephemeral" => TwoKeyLimiter("EGET"),
        _ => throw new ArgumentOutOfRangeException(nameof(keys), keys, null)
    };

    private static string NewKey(string space) => $"{space}-{Guid.NewGuid():N}/a";

    private static List<KeyValueParameter> KeyParameter(string key) => [new() { Key = "@key", Value = key }];

    private static KahunaClient ClientFor(KahunaTestHost host, string transport, KahunaOptions? options = null)
    {
        options ??= new();

        if (transport == "native")
            options.Transport = KahunaTransport.Native;

        return transport == "rest"
            ? new(host.RestUrl, communication: new RestCommunication(null, options), options: options)
            : new(host.GrpcUrl, options: options);
    }

    /// <summary>
    /// A node that counts the scripts that arrive at it. The count is taken behind the listeners, so an attempt that a
    /// transport repeats by itself is in it.
    /// </summary>
    private async Task<(KahunaTestHost Host, Func<int> Arrived)> StartCountingHost(bool nativeListener = false)
    {
        int arrived = 0;

        KahunaTestHost host = await KahunaTestHost.StartAsync(loggerFactory, Token, nativeListener: nativeListener, expose: node =>
            CountingKahuna.Wrap(node, method =>
            {
                if (method == nameof(IKahuna.TryExecuteTransactionScript))
                    Interlocked.Increment(ref arrived);
            }));

        return (host, () => Volatile.Read(ref arrived));
    }

    public class CountingKahuna : DispatchProxy
    {
        private IKahuna node = null!;

        private Action<string> onCall = null!;

        public static IKahuna Wrap(IKahuna node, Action<string> onCall)
        {
            IKahuna proxy = Create<IKahuna, CountingKahuna>();
            CountingKahuna counting = (CountingKahuna)(object)proxy;
            counting.node = node;
            counting.onCall = onCall;

            return proxy;
        }

        protected override object? Invoke(MethodInfo? targetMethod, object?[]? args)
        {
            onCall(targetMethod!.Name);

            return targetMethod.Invoke(node, BindingFlags.DoNotWrapExceptions, null, args, null);
        }
    }

    private static Task<KeyValueTransactionResult> Run(IKahuna kahuna, string script, List<KeyValueParameter>? parameters = null) =>
        kahuna.TryExecuteTransactionScript(Encoding.UTF8.GetBytes(script), null, parameters);

    private static async Task HoldKey(IKahuna kahuna, string key, KeyValueDurability durability)
    {
        (KeyValueResponseType locked, _, _, _) = await BaseCluster.RetryOnMustRetryAsync(
            () => kahuna.LocateAndTryAcquireExclusiveLock(Holder, key, 60_000, durability, Token), static r => r.Item1);

        Assert.Equal(KeyValueResponseType.Locked, locked);
    }

    private static async Task FreeKey(IKahuna kahuna, string key, KeyValueDurability durability)
    {
        (KeyValueResponseType released, _) = await kahuna.LocateAndTryReleaseExclusiveLock(Holder, key, durability, Token);

        Assert.Equal(KeyValueResponseType.Unlocked, released);
    }

    // ── the client runs the script again ─────────────────────────────────────

    /// <summary>
    /// Many callers of one limiter script start together, with no retry of their own. Each caller gets a decision, and
    /// the decisions add up to the limit.
    /// </summary>
    [Theory, CombinatorialData]
    public async Task CallersThatRaceForALock_AllGetADecision(
        [CombinatorialValues("grpc", "native", "rest")] string transport,
        [CombinatorialValues("one ephemeral", "one persistent", "persistent and ephemeral", "two ephemeral")] string keys)
    {
        await using KahunaTestHost host = await KahunaTestHost.StartAsync(loggerFactory, Token, nativeListener: transport == "native");
        using KahunaClient client = ClientFor(host, transport);

        string script = LimiterScript(keys);
        List<KeyValueParameter> parameters = [new() { Key = "@count", Value = NewKey("count") }, new() { Key = "@limit", Value = NewKey("limit") }];

        KahunaKeyValueTransactionResult[] results = await Task.WhenAll(
            Enumerable.Range(0, Callers).Select(_ => Task.Run(() => client.ExecuteKeyValueTransactionScript(script, null, parameters, Token), Token)));

        string[] decisions = [.. results.Select(static result => Encoding.UTF8.GetString(result.FirstValue ?? []))];

        Assert.Equal(Limit, decisions.Count(static decision => decision == "accepted"));
        Assert.Equal(Callers - Limit, decisions.Count(static decision => decision == "refused"));
    }

    /// <summary>A lock that never frees ends as an error that names the key, after the time the application accepts.</summary>
    [Theory]
    [InlineData("grpc")]
    [InlineData("native")]
    [InlineData("rest")]
    public async Task LockThatStaysHeld_ReachesTheCallerWhenTheTimeEnds(string transport)
    {
        await using KahunaTestHost host = await KahunaTestHost.StartAsync(loggerFactory, Token, nativeListener: transport == "native");
        using KahunaClient client = ClientFor(host, transport, new() { RetryTimeout = TimeSpan.FromMilliseconds(400) });

        string key = NewKey("held");
        await HoldKey(host.Kahuna, key, KeyValueDurability.Persistent);

        Stopwatch elapsed = Stopwatch.StartNew();
        KahunaException error = await Assert.ThrowsAsync<KahunaException>(() =>
            client.ExecuteKeyValueTransactionScript("SET @key 'mine'\nRETURN 1", null, KeyParameter(key), Token));

        Assert.Equal(KeyValueResponseType.MustRetry, error.KeyValueErrorCode);
        Assert.Equal($"Failed to acquire lock: {key} Persistent", error.Message);
        Assert.InRange(elapsed.ElapsedMilliseconds, 350, 10_000);
    }

    /// <summary>With no retry time the first refusal reaches the caller: the transport adds no attempt of its own.</summary>
    [Theory]
    [InlineData("grpc")]
    [InlineData("native")]
    [InlineData("rest")]
    public async Task ZeroRetryTimeout_RunsTheScriptOnce(string transport)
    {
        (KahunaTestHost host, Func<int> arrived) = await StartCountingHost(nativeListener: transport == "native");
        await using KahunaTestHost _ = host;
        using KahunaClient client = ClientFor(host, transport, new() { RetryTimeout = TimeSpan.Zero });

        string key = NewKey("held");
        await HoldKey(host.Kahuna, key, KeyValueDurability.Persistent);

        KahunaException error = await Assert.ThrowsAsync<KahunaException>(() =>
            client.ExecuteKeyValueTransactionScript("SET @key 'mine'\nRETURN 1", null, KeyParameter(key), Token));

        Assert.Equal(KeyValueResponseType.MustRetry, error.KeyValueErrorCode);
        Assert.Equal(1, arrived());
    }

    /// <summary>
    /// A script that ends without a commit, and a write in a snapshot script, give the same answer on each run. Their
    /// <see cref="KeyValueResponseType.Aborted"/> is a definite answer, so they run one time only.
    /// </summary>
    [Theory, CombinatorialData]
    public async Task ScriptThatAbortsByItsOwnDecision_RunsOnce(
        [CombinatorialValues("grpc", "rest")] string transport,
        [CombinatorialValues(
            "BEGIN SET @key 'mine' ROLLBACK END",
            "BEGIN SET @key 'mine' END",
            "BEGIN ESET @key 'mine' ROLLBACK END",
            "BEGIN (snapshot=1000) SET @key 'mine' COMMIT END")] string script)
    {
        (KahunaTestHost host, Func<int> arrived) = await StartCountingHost();
        await using KahunaTestHost _ = host;
        using KahunaClient client = ClientFor(host, transport);

        KahunaException error = await Assert.ThrowsAsync<KahunaException>(() =>
            client.ExecuteKeyValueTransactionScript(script, null, KeyParameter(NewKey("own")), Token));

        Assert.Equal(KeyValueResponseType.Aborted, error.KeyValueErrorCode);
        Assert.Equal(1, arrived());
    }

    /// <summary>
    /// A limiter has its own retry limit. A key that stays held costs one attempt plus <c>MaxRetries</c>, and the
    /// client adds none. Without a value the limit is 24.
    /// </summary>
    [Theory]
    [InlineData("grpc", 2, 3)]
    [InlineData("rest", 2, 3)]
    [InlineData("grpc", null, 25)]
    [InlineData("rest", null, 25)]
    public async Task Limiter_KeepsItsOwnRetryLimit(string transport, int? maxRetries, int attempts)
    {
        (KahunaTestHost host, Func<int> arrived) = await StartCountingHost();
        await using KahunaTestHost _ = host;
        using KahunaClient client = ClientFor(host, transport);

        string key = NewKey("limiter");
        await HoldKey(host.Kahuna, key, KeyValueDurability.Persistent);

        KahunaFixedWindowRateLimiterOptions options = new()
        {
            Key = key,
            Durability = KeyValueDurability.Persistent,
            PermitLimit = 1,
            Window = TimeSpan.FromMinutes(1),
            FailureMode = KahunaRateLimiterFailureMode.Throw
        };

        if (maxRetries is { } limit)
            options.MaxRetries = limit;

        await using KahunaFixedWindowRateLimiter limiter = new(client, options);

        KahunaException error = await Assert.ThrowsAsync<KahunaException>(async () => await limiter.AcquireAsync(1, Token));

        Assert.Equal(KeyValueResponseType.MustRetry, error.KeyValueErrorCode);
        Assert.Equal(attempts, arrived());
    }

    // ── the answer of the node ───────────────────────────────────────────────

    /// <summary>
    /// One held key refuses the script whether it is the only lock or one of several. The script gives back the locks
    /// it got, so the same script runs when the held key is free.
    /// </summary>
    [Theory, CombinatorialData]
    public async Task HeldKey_AnswersMustRetry_AndLeavesTheOtherKeysFree(
        [CombinatorialValues(KeyValueDurability.Persistent, KeyValueDurability.Ephemeral)] KeyValueDurability durability,
        bool severalKeys)
    {
        await using KahunaTestHost host = await KahunaTestHost.StartAsync(loggerFactory, Token);

        string set = durability == KeyValueDurability.Persistent ? "SET" : "ESET";
        string held = NewKey("zz-held");
        string free = NewKey("aa-free");
        string script = severalKeys ? $"{set} `{free}` 'mine'\n{set} `{held}` 'mine'\nRETURN 1" : $"{set} `{held}` 'mine'\nRETURN 1";

        await HoldKey(host.Kahuna, held, durability);

        KeyValueTransactionResult refused = await Run(host.Kahuna, script);

        Assert.Equal(KeyValueResponseType.MustRetry, refused.Type);
        Assert.Equal($"Failed to acquire lock: {held} {durability}", refused.Reason);

        // The lock on the free key was released with the refused run.
        await HoldKey(host.Kahuna, free, durability);
        await FreeKey(host.Kahuna, free, durability);
        await FreeKey(host.Kahuna, held, durability);

        KeyValueTransactionResult admitted = await Run(host.Kahuna, script);

        Assert.True(admitted.Type == KeyValueResponseType.Get, $"{admitted.Type}: {admitted.Reason}");
    }

    /// <summary>A bucket read takes a prefix lock, and a held prefix lock refuses the script in the same way.</summary>
    [Theory]
    [InlineData(KeyValueDurability.Persistent)]
    [InlineData(KeyValueDurability.Ephemeral)]
    public async Task HeldPrefix_AnswersMustRetry(KeyValueDurability durability)
    {
        await using KahunaTestHost host = await KahunaTestHost.StartAsync(loggerFactory, Token);

        string prefix = "bucket-" + Guid.NewGuid().ToString("N");
        string script = $"LET all = {(durability == KeyValueDurability.Persistent ? "GET" : "EGET")} BY BUCKET `{prefix}`\nRETURN count(all)";

        KeyValueResponseType locked = await BaseCluster.RetryOnMustRetryAsync(
            () => host.Kahuna.LocateAndTryAcquireExclusivePrefixLock(Holder, prefix, 60_000, durability, Token), static r => r);
        Assert.Equal(KeyValueResponseType.Locked, locked);

        KeyValueTransactionResult refused = await Run(host.Kahuna, script);

        Assert.Equal(KeyValueResponseType.MustRetry, refused.Type);
        Assert.Equal($"Failed to acquire prefix lock: {prefix} {durability}", refused.Reason);

        Assert.Equal(KeyValueResponseType.Unlocked, await host.Kahuna.LocateAndTryReleaseExclusivePrefixLock(Holder, prefix, durability, Token));

        KeyValueTransactionResult admitted = await Run(host.Kahuna, script);

        Assert.True(admitted.Type == KeyValueResponseType.Get, $"{admitted.Type}: {admitted.Reason}");
    }

    /// <summary>An empty key is refused on every run, so the client must not repeat the script.</summary>
    [Theory]
    [InlineData("SET @key 'mine'\nRETURN 1")]
    [InlineData("SET @key 'mine'\nSET `other/a` 'mine'\nRETURN 1")]
    [InlineData("LET all = GET BY BUCKET @key\nRETURN 1")]
    public async Task EmptyKey_StaysAborted(string script)
    {
        await using KahunaTestHost host = await KahunaTestHost.StartAsync(loggerFactory, Token);

        KeyValueTransactionResult refused = await Run(host.Kahuna, script, KeyParameter(""));

        Assert.Equal(KeyValueResponseType.Aborted, refused.Type);
        Assert.StartsWith("Failed to acquire", refused.Reason);
    }

    /// <summary>
    /// Only the answers that end without the caller make the script retryable. A response type added later stays a
    /// definite answer until it is listed.
    /// </summary>
    [Fact]
    public void OnlyTransientLockAnswers_AreRetryable()
    {
        KeyValueResponseType[] retryable =
        [
            .. Enum.GetValues<KeyValueResponseType>().Where(static type => ScriptLockRefusal.ForKey("k", KeyValueDurability.Persistent, type) is KahunaRetryableException)
        ];

        Assert.Equal(
            new[] { KeyValueResponseType.AlreadyLocked, KeyValueResponseType.MustRetry, KeyValueResponseType.WaitingForReplication }.Order(),
            retryable.Distinct().Order());

        Assert.IsType<KahunaAbortedException>(ScriptLockRefusal.ForPrefix("p", KeyValueDurability.Persistent, KeyValueResponseType.PrefixLockUnsupportedOnRangedSpace));
    }
}
