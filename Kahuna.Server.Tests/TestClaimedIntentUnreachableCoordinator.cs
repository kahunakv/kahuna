using System.Diagnostics;
using System.Text;

using Kahuna.Server.Communication.Internode;
using Kahuna.Server.KeyValues;
using Kahuna.Server.KeyValues.Ranges;
using Kahuna.Server.KeyValues.Transactions;
using Kahuna.Server.KeyValues.Transactions.Data;
using Kahuna.Shared.KeyValue;

using Kommander.Time;

using Microsoft.Extensions.Logging;

using Nixie;

namespace Kahuna.Server.Tests;

/// <summary>
/// The commit of a transaction claimed its write intents on two other nodes, and then its coordinator cannot be
/// reached: it is stopped, it is silent, or its links are cut while it runs. No node that answers holds the session,
/// and one node gives no answer. The record at the anchor then decides what happens to the claims, so a read, a scan
/// or a split that meets one is served while the coordinator stays away, and a commit of a coordinator that is alive
/// cannot land after that.
/// </summary>
public sealed class TestClaimedIntentUnreachableCoordinator : IDisposable
{
    private static readonly TimeSpan RunDeadline = TimeSpan.FromMinutes(4);

    private static readonly TimeSpan RetryPause = TimeSpan.FromMilliseconds(25);

    /// <summary>The longest time from the first refused request to the first served one.</summary>
    private const int ServedWithinMs = 10_000;

    private const int CoordinatorPartition = 1;

    /// <summary>The partition of the claimed key, and of the upper range of <see cref="Space"/>.</summary>
    private const int ClaimPartition = 2;

    /// <summary>The partition of the record anchor, and of the lower range of <see cref="Space"/>.</summary>
    private const int AnchorPartition = 3;

    /// <summary>A key space with two ranges that split at <see cref="Boundary"/>.</summary>
    private const string Space = "claim:rows";

    private const string Boundary = Space + "/m";

    private const string RangedKey = Space + "/p";

    private readonly RecordingLogProvider recorder = new();

    private readonly ILoggerFactory loggerFactory;

    private readonly ITestOutputHelper output;

    public TestClaimedIntentUnreachableCoordinator(ITestOutputHelper outputHelper)
    {
        output = outputHelper;
        loggerFactory = TestLogFactory.Create(outputHelper, quietKommander: true, recorder: recorder);
    }

    public void Dispose()
    {
        loggerFactory.Dispose();
        recorder.Dispose();
    }

    /// <summary>How the coordinator goes away.</summary>
    public enum Loss
    {
        /// <summary>The node is stopped. A call to it fails at once.</summary>
        Stopped,

        /// <summary>The node gives no answer and no error, as a machine that is gone. A call to it ends at the time
        /// limit of the caller.</summary>
        Silent
    }

    // ── fixture ─────────────────────────────────────────────────────────────────

    /// <summary>
    /// A cluster of three members: one holds the sessions, one leads the partition of the claimed key and the meta
    /// partition, and one leads the partition of the anchor.
    /// </summary>
    private sealed class Rig(EmbeddedKahunaCluster cluster, int owner, int claimLeader, int anchorLeader) : IAsyncDisposable
    {
        public EmbeddedKahunaCluster Cluster { get; } = cluster;

        public int Owner { get; } = owner;

        public int ClaimLeader { get; } = claimLeader;

        public int AnchorLeader { get; } = anchorLeader;

        public SilentMember Calls { get; } = new();

        public IKahuna Node(int member) => Cluster.GetNode(member).Kahuna;

        public KahunaManager Manager(int member) => (KahunaManager)Cluster.GetNode(member).Kahuna;

        public OrphanedIntentChecker Checker => Manager(ClaimLeader).KeyValues.OrphanedIntents;

        public DurableTransactionFinalizer Finalizer => Manager(Owner).KeyValues.Coordinator.DurableFinalizerForTests;

        public TransactionRecord? RecordOn(int member, HLCTimestamp transactionId) => Manager(member).DurableTransactionRecordStore.Get(transactionId, 1);

        public ValueTask DisposeAsync() => Cluster.DisposeAsync();
    }

    /// <summary>
    /// Makes the calls to and from one member end with no answer: each one waits for the limit of its caller, and at
    /// the longest for the deadline of the transport.
    /// </summary>
    private sealed class SilentMember : IInterNodeCallGate
    {
        private static readonly TimeSpan TransportDeadline = TimeSpan.FromSeconds(10);

        private long lastCallId;

        /// <summary>The endpoint of the silent member, or null when every member answers.</summary>
        public volatile string? Endpoint;

        /// <summary>Runs for each call to another member before it is sent, with the caller and the operation.</summary>
        public volatile Func<string, string, CancellationToken, Task>? BeforeCall;

        /// <summary>Runs after each call to another member ended there, with the caller and the operation. The reply is
        /// lost when it returns false.</summary>
        public volatile Func<string, string, bool>? AfterCall;

        private readonly System.Collections.Concurrent.ConcurrentDictionary<long, (string From, string Operation)> open = [];

        public async ValueTask<InterNodeCallTicket> AdmitAsync(string from, string to, string operation, CancellationToken cancellationToken)
        {
            long id = Interlocked.Increment(ref lastCallId);

            if (BeforeCall is { } before)
                await before(from, operation, cancellationToken);

            if (AfterCall is not null)
                open[id] = (from, operation);

            if (Endpoint is not { } silent || (from != silent && to != silent))
                return new(id, InterNodeCallFate.Deliver);

            await Task.Delay(TransportDeadline, cancellationToken);
            return new(id, InterNodeCallFate.LoseRequest);
        }

        public ValueTask<bool> ReleaseReplyAsync(InterNodeCallTicket ticket, CancellationToken cancellationToken) =>
            new(!open.TryRemove(ticket.CallId, out (string From, string Operation) call) || AfterCall is not { } after || after(call.From, call.Operation));

        public CancellationToken ConnectionOf(IKahuna target) => CancellationToken.None;

        public void Abandon(InterNodeCallTicket ticket, Task call, CancellationToken connection) =>
            _ = call.ContinueWith(static ended => _ = ended.Exception, CancellationToken.None, TaskContinuationOptions.OnlyOnFaulted, TaskScheduler.Default);
    }

    /// <summary>Holds a finalize of the coordinator at a test hook until the test releases it, or fails it there.</summary>
    private sealed class Hold
    {
        private readonly TaskCompletionSource reached = new(TaskCreationOptions.RunContinuationsAsynchronously);

        private readonly TaskCompletionSource release = new(TaskCreationOptions.RunContinuationsAsynchronously);

        public Task Reached => reached.Task.WaitAsync(TimeSpan.FromSeconds(30));

        public async Task WaitAsync(CancellationToken token)
        {
            reached.TrySetResult();
            await release.Task.WaitAsync(token);
        }

        public void Release() => release.TrySetResult();

        public void Fail() => release.TrySetException(new OperationCanceledException("the coordinator stopped"));
    }

    private async Task<Rig> StartAsync(CancellationToken ct, Action<EmbeddedKahunaOptions>? configure = null)
    {
        EmbeddedKahunaOptions options = TestEmbeddedKahunaCluster.ClusterOptions();
        options.RangeMergeMinSize = 0;
        configure?.Invoke(options);

        EmbeddedKahunaCluster cluster = await EmbeddedKahunaCluster.CreateInMemoryAsync(3, options, loggerFactory, ct);

        int owner = await cluster.GetLeaderIndexAsync(CoordinatorPartition, ct);
        Rig rig = new(cluster, owner, (owner + 1) % 3, (owner + 2) % 3);

        await MoveLeaderAsync(cluster, RangeMapStore.MetaPartitionId, rig.ClaimLeader, ct);
        await MoveLeaderAsync(cluster, ClaimPartition, rig.ClaimLeader, ct);
        await MoveLeaderAsync(cluster, AnchorPartition, rig.AnchorLeader, ct);
        await MoveLeaderAsync(cluster, CoordinatorPartition, rig.Owner, ct);

        cluster.InterNode.InstallCallGate(rig.Calls);
        return rig;
    }

    private static async Task MoveLeaderAsync(EmbeddedKahunaCluster cluster, int partition, int target, CancellationToken ct)
    {
        string endpoint = cluster.GetEndpoint(target);
        long deadline = Environment.TickCount64 + 60_000;

        while (true)
        {
            int leader = await cluster.GetLeaderIndexAsync(partition, ct);
            if (leader != target)
                await cluster.GetNode(leader).Raft.TransferLeadershipAsync(partition, endpoint, ct);

            bool settled = await cluster.GetNode(target).Raft.AmILeaderIfHosted(partition, ct);
            for (int i = 0; settled && i < cluster.NodeCount; i++)
                settled = await cluster.GetNode(i).Raft.WaitForLeader(partition, ct) == endpoint;

            if (settled)
                return;

            Assert.True(Environment.TickCount64 < deadline, $"partition {partition} did not move to member {target}");
            await Task.Delay(100, ct);
        }
    }

    /// <summary>Gives <see cref="Space"/> two ranges and writes rows in both.</summary>
    private static async Task PlaceRangesAsync(Rig rig, CancellationToken ct)
    {
        for (int i = 0; i < rig.Cluster.NodeCount; i++)
            rig.Manager(i).RegisterKeyRange(Space);

        Assert.True(await rig.Manager(rig.ClaimLeader).RangeMapStore.MutateAsync(static _ =>
        [
            new RangeDescriptor { KeySpace = Space, EndKey = Boundary, PartitionId = AnchorPartition, Generation = 1 },
            new RangeDescriptor { KeySpace = Space, StartKey = Boundary, PartitionId = ClaimPartition, Generation = 1 }
        ], ct));

        for (int i = 0; i < rig.Cluster.NodeCount; i++)
        {
            int member = i;
            await WaitUntilAsync(() => rig.Manager(member).RangeMapStore.Current.FindAll(Space).Count == 2, $"member {member} has the two ranges", ct);
        }

        foreach (string row in (string[])["/a", "/b", "/n", "/o1", "/o2", "/p", "/q"])
            await WriteAsync(rig, Space + row, "old", ct);
    }

    private static string KeyOn(Rig rig, int partition, string tag)
    {
        string random = Guid.NewGuid().ToString("N")[..8];

        for (int i = 0; i < 4_096; i++)
        {
            string candidate = $"{tag}{i}/{random}";
            if (rig.Manager(rig.ClaimLeader).KeyValues.LocateDurablePartition(candidate).PartitionId == partition)
                return candidate;
        }

        throw new InvalidOperationException($"no key found for partition {partition}");
    }

    private static async Task WaitUntilAsync(Func<bool> condition, string what, CancellationToken ct, int timeoutMs = 30_000)
    {
        long deadline = Environment.TickCount64 + timeoutMs;

        while (!condition())
        {
            Assert.True(Environment.TickCount64 < deadline, $"not in time: {what}");
            await Task.Delay(RetryPause, ct);
        }
    }

    private static async Task WriteAsync(Rig rig, string key, string value, CancellationToken ct)
    {
        long deadline = Environment.TickCount64 + 30_000;

        while (true)
        {
            (KeyValueResponseType set, _, _) = await rig.Node(rig.ClaimLeader).LocateAndTrySetKeyValue(
                HLCTimestamp.Zero, key, Encoding.UTF8.GetBytes(value), null, -1, KeyValueFlags.Set, 0, KeyValueDurability.Persistent, ct);

            if (set == KeyValueResponseType.Set)
                return;

            Assert.True(set == KeyValueResponseType.MustRetry && Environment.TickCount64 < deadline, $"the write of {key} answered {set}");
            await Task.Delay(RetryPause, ct);
        }
    }

    /// <summary>Starts a transaction on the owner and stages <paramref name="value"/> on each key. The first key is the
    /// record anchor.</summary>
    private static async Task<TransactionHandle> StageAsync(Rig rig, string value, CancellationToken ct, params string[] keys)
    {
        IKahuna owner = rig.Node(rig.Owner);

        (KeyValueResponseType started, TransactionHandle handle) = await owner.LocateAndStartTransaction(
            new KeyValueTransactionOptions
            {
                CoordinatorPartitionId = CoordinatorPartition,
                Locking = KeyValueTransactionLocking.Pessimistic,
                AsyncRelease = true,
                Timeout = 60_000
            }, ct);
        Assert.Equal(KeyValueResponseType.Set, started);

        foreach (string key in keys)
        {
            long deadline = Environment.TickCount64 + 30_000;

            while (true)
            {
                (KeyValueResponseType set, _, _) = await owner.LocateAndTrySetKeyValue(
                    handle.TransactionId, key, Encoding.UTF8.GetBytes(value), null, -1, KeyValueFlags.Set, 0,
                    KeyValueDurability.Persistent, ct, coordinatorKey: handle.CoordinatorKey, operationId: TransactionOperationId.NewRandom());

                if (set == KeyValueResponseType.Set)
                    break;

                Assert.True(set == KeyValueResponseType.MustRetry && Environment.TickCount64 < deadline, $"the write of {key} answered {set}");
                await Task.Delay(RetryPause, ct);
            }
        }

        return handle with { RecordAnchorKey = keys[0] };
    }

    /// <summary>The write intent of a key, read from the actor of one member. The caller reads it while no request of
    /// the key runs there.</summary>
    private static KeyValueWriteIntent? IntentOn(Rig rig, int member, string key)
    {
        foreach (IActorRef<KeyValueActor, KeyValueRequest, KeyValueResponse> actorRef in rig.Manager(member).KeyValues.PersistentInstances)
        {
            if (((ActorRef<KeyValueActor, KeyValueRequest, KeyValueResponse>)actorRef).Runner.Actor is KeyValueActor actor
                && actor.GetContext().Store.TryGetValue(key, out KeyValueEntry? entry))
                return entry.WriteIntent;
        }

        return null;
    }

    private static void AssertClaimed(Rig rig, string key, string anchor)
    {
        KeyValueWriteIntent? intent = IntentOn(rig, rig.ClaimLeader, key);
        Assert.NotNull(intent);
        Assert.True(intent.HeldForCommit, $"{key} is not claimed");
        Assert.Equal(anchor, intent.RecordAnchorKey);
        Assert.True(intent.CommitTimestamp.IsNull(), $"{key} is prepared");
    }

    /// <summary>
    /// Runs the commit of <paramref name="handle"/> on the owner up to <paramref name="hold"/>, after its claim and
    /// before its first proposal, then makes the owner go away as <paramref name="loss"/> says. Returns when each
    /// partition has a leader on another member.
    /// </summary>
    private static async Task LoseTheCoordinatorAfterItsClaimAsync(Rig rig, TransactionHandle handle, Loss loss, Hold hold, CancellationToken ct)
    {
        rig.Finalizer.TestAfterStagedIntentClaimHook = (_, token) => hold.WaitAsync(token);
        _ = CommitOnTheOwner(rig, handle, ct);
        await hold.Reached;

        await LoseTheCoordinatorAsync(rig, loss, hold, ct);
    }

    /// <summary>Starts the commit on the owner. The task can fail when the owner stops, and nobody has to read that.</summary>
    private static Task<TransactionCommitAnswer> CommitOnTheOwner(Rig rig, TransactionHandle handle, CancellationToken ct)
    {
        IKahuna owner = rig.Node(rig.Owner);
        Task<TransactionCommitAnswer> commit = Task.Run(() => owner.LocateAndCommitTransaction(handle, ct), ct);
        _ = commit.ContinueWith(static ended => _ = ended.Exception, CancellationToken.None, TaskContinuationOptions.OnlyOnFaulted, TaskScheduler.Default);
        return commit;
    }

    private static async Task LoseTheCoordinatorAsync(Rig rig, Loss loss, Hold hold, CancellationToken ct)
    {
        if (loss == Loss.Silent)
        {
            rig.Calls.Endpoint = rig.Cluster.GetEndpoint(rig.Owner);
            rig.Cluster.RaftTransport.PartitionNode(rig.Cluster.GetEndpoint(rig.Owner));
        }
        else
        {
            rig.Cluster.IsolateNode(rig.Owner);
            hold.Fail();
            await rig.Cluster.StopNodeAsync(rig.Owner);
        }

        await WaitForLeadersWithoutTheOwnerAsync(rig, ct);
    }

    private static async Task WaitForLeadersWithoutTheOwnerAsync(Rig rig, CancellationToken ct)
    {
        long deadline = Environment.TickCount64 + 60_000;

        for (int partition = 0; partition <= AnchorPartition; partition++)
        {
            while (!await rig.Cluster.GetNode(rig.ClaimLeader).Raft.AmILeaderIfHosted(partition, ct)
                && !await rig.Cluster.GetNode(rig.AnchorLeader).Raft.AmILeaderIfHosted(partition, ct))
            {
                Assert.True(Environment.TickCount64 < deadline, $"partition {partition} has no leader without the owner");
                await Task.Delay(RetryPause, ct);
            }
        }
    }

    private static async Task<Dictionary<string, string>> ScanAsync(IKahuna node, CancellationToken ct)
    {
        Dictionary<string, string> rows = [];

        await foreach ((string key, ReadOnlyKeyValueEntry entry) in node.LocateAndScanRange(
            HLCTimestamp.Zero, Space, null, true, null, false, 100, HLCTimestamp.Zero, KeyValueDurability.Persistent, ct))
            rows[key[Space.Length..]] = Encoding.UTF8.GetString(entry.Value!);

        return rows;
    }

    // ── a scan and a split ──────────────────────────────────────────────────────

    /// <summary>
    /// The claim is in the second range of a key space. A scan with no timestamp reads both ranges, so it meets the
    /// claim. It is served while the coordinator stays away, and it shows the committed value of the claimed row.
    /// </summary>
    [Theory]
    [InlineData(Loss.Stopped)]
    [InlineData(Loss.Silent)]
    public async Task ScanOverTwoRanges_IsServed_WhileTheCoordinatorOfAClaimStaysAway(Loss loss)
    {
        using CancellationTokenSource cts = new(RunDeadline);
        CancellationToken ct = cts.Token;

        await using Rig rig = await StartAsync(ct);
        await PlaceRangesAsync(rig, ct);

        string anchor = KeyOn(rig, AnchorPartition, "anchor");
        TransactionHandle handle = await StageAsync(rig, "new", ct, anchor, RangedKey);

        Hold hold = new();
        await LoseTheCoordinatorAfterItsClaimAsync(rig, handle, loss, hold, ct);
        AssertClaimed(rig, RangedKey, anchor);

        Stopwatch blocked = Stopwatch.StartNew();
        Dictionary<string, string>? rows = null;

        while (rows is null)
        {
            try
            {
                rows = await ScanAsync(rig.Node(rig.AnchorLeader), ct);
            }
            catch (KahunaServerException ex)
            {
                output.WriteLine($"{blocked.ElapsedMilliseconds} ms: the scan failed: {ex.Message}");
                Assert.True(blocked.ElapsedMilliseconds < ServedWithinMs, $"no scan was served in {blocked.ElapsedMilliseconds} ms: {ex.Message}");
            }
        }

        output.WriteLine($"{blocked.ElapsedMilliseconds} ms: the scan was served");
        Assert.InRange(blocked.ElapsedMilliseconds, 0, ServedWithinMs);
        Assert.Equal(["/a", "/b", "/n", "/o1", "/o2", "/p", "/q"], rows.Keys.Order(StringComparer.Ordinal));
        Assert.All(rows.Values, static value => Assert.Equal("old", value));

        hold.Fail();
    }

    /// <summary>
    /// The claim is in the half of a range that a split moves. The copy of the split reads that half at a timestamp, so
    /// it meets the claim. The split completes while the coordinator stays away.
    /// </summary>
    [Theory]
    [InlineData(Loss.Stopped)]
    [InlineData(Loss.Silent)]
    public async Task SplitThatMovesTheClaimedKey_Completes_WhileTheCoordinatorStaysAway(Loss loss)
    {
        using CancellationTokenSource cts = new(RunDeadline);
        CancellationToken ct = cts.Token;

        await using Rig rig = await StartAsync(ct);
        await PlaceRangesAsync(rig, ct);

        string anchor = KeyOn(rig, AnchorPartition, "anchor");
        TransactionHandle handle = await StageAsync(rig, "new", ct, anchor, RangedKey);

        Hold hold = new();
        await LoseTheCoordinatorAfterItsClaimAsync(rig, handle, loss, hold, ct);
        AssertClaimed(rig, RangedKey, anchor);

        Stopwatch blocked = Stopwatch.StartNew();
        SplitOutcome outcome;

        do
        {
            outcome = await rig.Manager(rig.ClaimLeader).ForceSplitAtKeyAsync(Space, Space + "/o", null, ct);
            output.WriteLine($"{blocked.ElapsedMilliseconds} ms: the split ended with {outcome.Status} {outcome.Detail}");
        }
        while (!outcome.IsSuccess && blocked.ElapsedMilliseconds < ServedWithinMs);

        Assert.True(outcome.IsSuccess, $"no split completed in {blocked.ElapsedMilliseconds} ms: {outcome.Status} {outcome.Detail}");
        Assert.Equal(outcome.NewPartitionId, rig.Manager(rig.ClaimLeader).RangeMapStore.Current.Find(Space, RangedKey)!.PartitionId);

        hold.Fail();
    }

    /// <summary>
    /// A dead transaction has claims on three rows of a range, and two others have one each. A scan stops at the first
    /// claim that it meets, so it meets them one after the other. The claims of one transaction cost one question to the
    /// silent member, and the scan is served in time.
    /// </summary>
    [Fact]
    public async Task ScanOverSeveralClaims_AsksTheSilentMemberOnceForEachTransaction()
    {
        using CancellationTokenSource cts = new(RunDeadline);
        CancellationToken ct = cts.Token;

        await using Rig rig = await StartAsync(ct);
        await PlaceRangesAsync(rig, ct);

        TransactionHandle three = await StageAsync(rig, "new", ct, KeyOn(rig, AnchorPartition, "anchor"), Space + "/n", Space + "/o2", Space + "/q");
        TransactionHandle second = await StageAsync(rig, "new", ct, KeyOn(rig, AnchorPartition, "anchor"), Space + "/o1");
        TransactionHandle third = await StageAsync(rig, "new", ct, KeyOn(rig, AnchorPartition, "anchor"), Space + "/p");

        int claimed = 0;
        Hold hold = new();
        rig.Finalizer.TestAfterStagedIntentClaimHook = (_, token) =>
        {
            Interlocked.Increment(ref claimed);
            return hold.WaitAsync(token);
        };

        foreach (TransactionHandle handle in (TransactionHandle[])[three, second, third])
            _ = CommitOnTheOwner(rig, handle, ct);

        await WaitUntilAsync(() => Volatile.Read(ref claimed) == 3, "the three commits claimed their intents", ct);
        await LoseTheCoordinatorAsync(rig, Loss.Silent, hold, ct);

        Stopwatch blocked = Stopwatch.StartNew();
        Dictionary<string, string>? rows = null;

        while (rows is null)
        {
            try
            {
                rows = await ScanAsync(rig.Node(rig.AnchorLeader), ct);
            }
            catch (KahunaServerException ex)
            {
                output.WriteLine($"{blocked.ElapsedMilliseconds} ms: the scan failed: {ex.Message}");
                Assert.True(blocked.ElapsedMilliseconds < 3 * ServedWithinMs, "no scan was served");
            }
        }

        output.WriteLine($"{blocked.ElapsedMilliseconds} ms: the scan was served");
        Assert.InRange(blocked.ElapsedMilliseconds, 0, ServedWithinMs);
        Assert.All(rows.Values, static value => Assert.Equal("old", value));
        await AssertReleasedAsync(rig, 5, ct);

        hold.Fail();
    }

    /// <summary>
    /// The silent coordinator had forty transactions in their commit, each with a claim on one key. The leader runs at
    /// most sixteen checks at once, and each one waits for the silent member. Forty readers ask for the keys at the same
    /// time, and each is served in time.
    /// </summary>
    [Fact]
    public async Task ManyClaimsOfASilentCoordinator_AreAllDropped_WithinTheTimeOfOneRead()
    {
        using CancellationTokenSource cts = new(RunDeadline);
        CancellationToken ct = cts.Token;

        const int transactions = 40;

        await using Rig rig = await StartAsync(ct);

        string[] keys = new string[transactions];
        TransactionHandle[] handles = new TransactionHandle[transactions];

        for (int i = 0; i < transactions; i++)
        {
            keys[i] = KeyOn(rig, ClaimPartition, "burst" + i + "-");
            await WriteAsync(rig, keys[i], "old", ct);
        }

        for (int i = 0; i < transactions; i++)
            handles[i] = await StageAsync(rig, "new", ct, KeyOn(rig, AnchorPartition, "anchor"), keys[i]);

        int claimed = 0;
        Hold hold = new();
        rig.Finalizer.TestAfterStagedIntentClaimHook = (_, token) =>
        {
            Interlocked.Increment(ref claimed);
            return hold.WaitAsync(token);
        };

        foreach (TransactionHandle handle in handles)
            _ = CommitOnTheOwner(rig, handle, ct);

        await WaitUntilAsync(() => Volatile.Read(ref claimed) == transactions, "every commit claimed its intent", ct);
        await LoseTheCoordinatorAsync(rig, Loss.Silent, hold, ct);

        HLCTimestamp snapshot = Now(rig, rig.ClaimLeader);
        (string? Value, long ServedAfterMs)[] served = await Task.WhenAll(keys.Select(key => ReadUntilServedAsync(rig, rig.ClaimLeader, key, snapshot, ct, 3 * ServedWithinMs)));

        output.WriteLine($"served after {string.Join(' ', served.Select(static read => read.ServedAfterMs).Order())} ms, {rig.Checker.Ended(OrphanedIntentCheckResult.NotStarted)} checks not started");
        Assert.All(served, static read => Assert.Equal("old", read.Value));
        Assert.InRange(served.Max(static read => read.ServedAfterMs), 0, ServedWithinMs);

        hold.Fail();
    }

    // ── an owner that is alive ──────────────────────────────────────────────────

    private static HLCTimestamp Now(Rig rig, int member)
    {
        Kommander.IRaft raft = rig.Cluster.GetNode(member).Raft;
        return raft.HybridLogicalClock.TrySendOrLocalEvent(raft.GetLocalNodeId());
    }

    /// <summary>Reads <paramref name="key"/> at <paramref name="snapshot"/> until the read is served. Zero reads the
    /// latest value.</summary>
    private static async Task<(string? Value, long ServedAfterMs)> ReadUntilServedAsync(
        Rig rig, int member, string key, HLCTimestamp snapshot, CancellationToken ct, int timeoutMs = ServedWithinMs)
    {
        Stopwatch blocked = Stopwatch.StartNew();

        while (true)
        {
            (KeyValueResponseType type, ReadOnlyKeyValueEntry? entry) = await rig.Node(member).LocateAndTryGetValue(
                HLCTimestamp.Zero, key, -1, snapshot, KeyValueDurability.Persistent, ct);

            if (type is KeyValueResponseType.Get or KeyValueResponseType.DoesNotExist)
                return (entry?.Value is { } value ? Encoding.UTF8.GetString(value) : null, blocked.ElapsedMilliseconds);

            Assert.True(blocked.ElapsedMilliseconds < timeoutMs, $"the read of {key} at {snapshot} still answers {type} after {blocked.ElapsedMilliseconds} ms");
            await Task.Delay(RetryPause, ct);
        }
    }

    /// <summary>Fails each call between the owner and the leader of the claimed key. The logs still replicate, and the
    /// owner can still call the leader of the anchor.</summary>
    private static void CutTheOwnerFromTheClaim(Rig rig)
    {
        rig.Cluster.InterNode.BlockLink(rig.Cluster.GetEndpoint(rig.Owner), rig.Cluster.GetEndpoint(rig.ClaimLeader));
        rig.Cluster.InterNode.BlockLink(rig.Cluster.GetEndpoint(rig.ClaimLeader), rig.Cluster.GetEndpoint(rig.Owner));
    }

    private static async Task<TransactionCommitAnswer> CommitUntilAnsweredAsync(IKahuna node, TransactionHandle handle, CancellationToken ct)
    {
        long deadline = Environment.TickCount64 + 60_000;

        while (true)
        {
            TransactionCommitAnswer answer = await node.LocateAndCommitTransaction(handle, ct);
            if (answer.Type != KeyValueResponseType.MustRetry)
                return answer;

            Assert.True(Environment.TickCount64 < deadline, $"the commit kept answering MustRetry: {answer.Refusal} {answer.Reason}");
            await Task.Delay(RetryPause, ct);
        }
    }

    /// <summary>The checks of the leader of the claimed key dropped <paramref name="count"/> claims with a member that gave
    /// no answer. A check counts and logs its drop after the key is free, so a read can be served before that.</summary>
    private static async Task AssertReleasedAsync(Rig rig, int count, CancellationToken ct)
    {
        await WaitUntilAsync(() => rig.Checker.Ended(OrphanedIntentCheckResult.ReleasedWithUnansweredPeer) >= count, $"the checks dropped {count} claims", ct);
        Assert.Equal(count, rig.Checker.Ended(OrphanedIntentCheckResult.ReleasedWithUnansweredPeer));
    }

    /// <summary>The answer of a commit whose transaction has an abort record. The owner can read that record at the anchor
    /// of its idle session before the commit is sent again. It then ends the session with a rollback, and the commit
    /// gets that outcome.</summary>
    private void AssertNotCommitted(TransactionCommitAnswer answer)
    {
        output.WriteLine($"the commit that was sent again answered {answer.Type} {answer.Refusal}: {answer.Reason}");
        Assert.True(answer.Type is KeyValueResponseType.Aborted or KeyValueResponseType.RolledBack, $"the commit answered {answer.Type}");
    }

    /// <summary>Every member holds <paramref name="decision"/> and no prepared intent, and serves <paramref name="value"/>
    /// for each key.</summary>
    private static async Task AssertOutcomeAsync(Rig rig, TransactionHandle handle, TransactionDecision decision, string value, CancellationToken ct, params string[] keys)
    {
        for (int i = 0; i < rig.Cluster.NodeCount; i++)
        {
            int member = i;
            await WaitUntilAsync(() => rig.RecordOn(member, handle.TransactionId)?.Decision == decision,
                $"member {member} holds {decision}, and it holds {rig.RecordOn(member, handle.TransactionId)?.Decision.ToString() ?? "no record"}", ct);

            foreach (string key in keys)
            {
                await WaitUntilAsync(() => rig.Manager(member).DurablePreparedIntentStore.Get(key) is null, $"member {member} settles {key}", ct);
                Assert.Equal(value, (await ReadUntilServedAsync(rig, member, key, HLCTimestamp.Zero, ct, 30_000)).Value);
            }
        }
    }

    /// <summary>
    /// The bundle of a one-phase commit is ready to leave the owner, and its claim is on the key. The owner is alive and
    /// cannot reach the leader of the key. A snapshot read there meets the claim and is served the old value, because
    /// the check wrote an abort at the anchor first. The bundle arrives after the links heal. It is refused, so the read
    /// asked again gives the same value.
    /// </summary>
    [Fact]
    public async Task OnePhaseBundleThatArrivesAfterTheAbort_IsRefused_AndTheSnapshotStaysTheSame()
    {
        using CancellationTokenSource cts = new(RunDeadline);
        CancellationToken ct = cts.Token;

        await using Rig rig = await StartAsync(ct, static options => options.OnePhaseApplyTimeValidation = true);

        string key = KeyOn(rig, ClaimPartition, "one");
        await WriteAsync(rig, key, "old", ct);
        TransactionHandle handle = await StageAsync(rig, "new", ct, key);

        Hold hold = new();
        rig.Finalizer.TestAfterReadSetValidationHook = hold.WaitAsync;
        Task<TransactionCommitAnswer> commit = CommitOnTheOwner(rig, handle, ct);
        await hold.Reached;

        AssertClaimed(rig, key, key);
        CutTheOwnerFromTheClaim(rig);

        HLCTimestamp snapshot = Now(rig, rig.ClaimLeader);
        (string? value, long servedAfterMs) = await ReadUntilServedAsync(rig, rig.ClaimLeader, key, snapshot, ct);
        output.WriteLine($"the snapshot read was served after {servedAfterMs} ms");
        Assert.Equal("old", value);
        await AssertReleasedAsync(rig, 1, ct);

        rig.Cluster.UnblockAllLinks();
        hold.Release();

        TransactionCommitAnswer answer = await commit;
        if (answer.Type == KeyValueResponseType.MustRetry)
            answer = await CommitUntilAnsweredAsync(rig.Node(rig.Owner), handle, ct);

        // A commit below the snapshot would change what the snapshot already returned.
        Assert.Equal("old", (await ReadUntilServedAsync(rig, rig.ClaimLeader, key, snapshot, ct)).Value);
        Assert.Equal(KeyValueResponseType.Aborted, answer.Type);
        await AssertOutcomeAsync(rig, handle, TransactionDecision.Abort, "old", ct, key);
        await WaitUntilAsync(() => !rig.Manager(rig.Owner).TransactionCoordinator.HasSession(handle.TransactionId), "the owner ends the session", ct);
    }

    /// <summary>
    /// The bundle of a one-phase commit is first in the log of the anchor, and the owner cannot be reached from then on:
    /// the reply is lost. A snapshot read above the commit gives the new value, no claim is dropped, and the owner
    /// reports the commit after the links heal.
    /// </summary>
    [Fact]
    public async Task OnePhaseBundleThatIsFirstInTheLog_Wins_AndNoClaimIsDropped()
    {
        using CancellationTokenSource cts = new(RunDeadline);
        CancellationToken ct = cts.Token;

        await using Rig rig = await StartAsync(ct, static options => options.OnePhaseApplyTimeValidation = true);

        string key = KeyOn(rig, ClaimPartition, "one");
        await WriteAsync(rig, key, "old", ct);
        TransactionHandle handle = await StageAsync(rig, "new", ct, key);

        TaskCompletionSource bundled = new(TaskCreationOptions.RunContinuationsAsynchronously);
        string owner = rig.Cluster.GetEndpoint(rig.Owner);

        rig.Calls.AfterCall = (from, operation) =>
        {
            if (from != owner || operation != nameof(IInterNodeCommunication.DurableOnePhase))
                return true;

            CutTheOwnerFromTheClaim(rig);
            bundled.TrySetResult();
            return false;
        };

        Task<TransactionCommitAnswer> commit = CommitOnTheOwner(rig, handle, ct);
        await bundled.Task.WaitAsync(TimeSpan.FromSeconds(30), ct);

        HLCTimestamp snapshot = Now(rig, rig.ClaimLeader);
        Stopwatch reads = Stopwatch.StartNew();

        while (reads.ElapsedMilliseconds < 3_000)
        {
            Assert.Equal("new", (await ReadUntilServedAsync(rig, rig.ClaimLeader, key, snapshot, ct)).Value);
            await Task.Delay(100, ct);
        }

        Assert.Equal(0, rig.Checker.IntentsReleased);

        rig.Calls.AfterCall = null;
        rig.Cluster.UnblockAllLinks();

        TransactionCommitAnswer answer = await commit;
        if (answer.Type == KeyValueResponseType.MustRetry)
            answer = await CommitUntilAnsweredAsync(rig.Node(rig.Owner), handle, ct);

        Assert.Equal(KeyValueResponseType.Committed, answer.Type);
        await AssertOutcomeAsync(rig, handle, TransactionDecision.Commit, "new", ct, key);
    }

    /// <summary>What a finalize over two partitions did when its owner is cut off.</summary>
    public enum Reached
    {
        /// <summary>The claim. Nothing is in a log.</summary>
        Claim,

        /// <summary>The record and the prepare of the anchor partition. The prepare of the claimed key cannot arrive.</summary>
        OnePrepare
    }

    /// <summary>
    /// A commit over two partitions, in two rounds or in one staged round, and its owner is alive and cannot reach the
    /// leader of one participant. A snapshot read of the claimed key there is served the old value, which means that the
    /// record at the anchor is an abort. The commit that goes on after the heal is aborted on both partitions.
    /// </summary>
    [Theory]
    [InlineData(false, Reached.Claim)]
    [InlineData(false, Reached.OnePrepare)]
    [InlineData(true, Reached.Claim)]
    [InlineData(true, Reached.OnePrepare)]
    public async Task CommitOverTwoPartitions_OfAnOwnerThatIsCutOff_HasOneOutcome(bool staged, Reached reached)
    {
        using CancellationTokenSource cts = new(RunDeadline);
        CancellationToken ct = cts.Token;

        await using Rig rig = await StartAsync(ct, options =>
        {
            options.OnePhaseApplyTimeValidation = true;
            options.DurableStagedCommit = staged;

            // A session whose release was not acknowledged stays until the next sweep.
            options.CollectionInterval = TimeSpan.FromSeconds(5);
        });

        string anchor = KeyOn(rig, AnchorPartition, "anchor"), key = KeyOn(rig, ClaimPartition, "two");
        await WriteAsync(rig, anchor, "old", ct);
        await WriteAsync(rig, key, "old", ct);

        if (staged)
            await ConfirmStagedCommitsAsync(rig, ct);

        TransactionHandle handle = await StageAsync(rig, "new", ct, anchor, key);

        Hold hold = new();
        rig.Finalizer.TestAfterStagedIntentClaimHook = (_, token) => hold.WaitAsync(token);
        Task<TransactionCommitAnswer> commit = CommitOnTheOwner(rig, handle, ct);
        await hold.Reached;
        rig.Finalizer.TestAfterStagedIntentClaimHook = null;

        AssertClaimed(rig, key, anchor);
        CutTheOwnerFromTheClaim(rig);

        if (reached == Reached.OnePrepare)
        {
            hold.Release();
            await WaitUntilAsync(() => rig.RecordOn(rig.AnchorLeader, handle.TransactionId) is not null, "the anchor holds the record", ct);
            Assert.Equal(staged ? TransactionDecision.Staged : TransactionDecision.Undecided, rig.RecordOn(rig.AnchorLeader, handle.TransactionId)!.Decision);
        }

        // An undecided record keeps the claim until its decision deadline.
        HLCTimestamp snapshot = Now(rig, rig.ClaimLeader);
        (string? value, long servedAfterMs) = await ReadUntilServedAsync(rig, rig.ClaimLeader, key, snapshot, ct, reached == Reached.Claim ? ServedWithinMs : 60_000);
        output.WriteLine($"the snapshot read was served after {servedAfterMs} ms, {rig.Checker.Ended(OrphanedIntentCheckResult.LeftForRecord)} checks left the claim to the record");
        Assert.Equal("old", value);
        Assert.Equal(TransactionDecision.Abort, rig.RecordOn(rig.AnchorLeader, handle.TransactionId)!.Decision);

        rig.Cluster.UnblockAllLinks();
        hold.Release();

        TransactionCommitAnswer answer = await commit;
        output.WriteLine($"the commit answered {answer.Type} {answer.Refusal}: {answer.Reason}");
        if (answer.Type == KeyValueResponseType.MustRetry)
            answer = await CommitUntilAnsweredAsync(rig.Node(rig.Owner), handle, ct);

        AssertNotCommitted(answer);
        await AssertOutcomeAsync(rig, handle, TransactionDecision.Abort, "old", ct, anchor, key);
        Assert.Equal("old", (await ReadUntilServedAsync(rig, rig.ClaimLeader, key, snapshot, ct)).Value);
    }

    private static Task ConfirmStagedCommitsAsync(Rig rig, CancellationToken ct) =>
        WaitUntilAsync(
            () => rig.Manager(rig.Owner).KeyValues.StagedCommitGuard!.ConfirmedFor(
                [new DurablePartitionPrepare(AnchorPartition, [], []), new DurablePartitionPrepare(ClaimPartition, [], [])]),
            "the replicas confirm the staged commit", ct);

    /// <summary>
    /// The client of a staged commit has its answer, and the owner is cut off before it records the decision. A snapshot
    /// read of a written key gives the new value, on the leader that cannot reach the owner too, and the transaction
    /// stays committed.
    /// </summary>
    [Fact]
    public async Task StagedCommitThatItsClientKnows_StaysCommitted_WhenTheOwnerIsCutOff()
    {
        using CancellationTokenSource cts = new(RunDeadline);
        CancellationToken ct = cts.Token;

        await using Rig rig = await StartAsync(ct, static options =>
        {
            options.OnePhaseApplyTimeValidation = true;
            options.DurableStagedCommit = true;
        });

        string anchor = KeyOn(rig, AnchorPartition, "anchor"), key = KeyOn(rig, ClaimPartition, "two");
        await WriteAsync(rig, anchor, "old", ct);
        await WriteAsync(rig, key, "old", ct);
        await ConfirmStagedCommitsAsync(rig, ct);

        TransactionHandle handle = await StageAsync(rig, "new", ct, anchor, key);

        Hold hold = new();
        rig.Finalizer.TestBeforeCommitDecisionHook = (_, token) => hold.WaitAsync(token);
        Assert.Equal(KeyValueResponseType.Committed, (await rig.Node(rig.Owner).LocateAndCommitTransaction(handle, ct)).Type);
        await hold.Reached;

        CutTheOwnerFromTheClaim(rig);

        HLCTimestamp snapshot = Now(rig, rig.ClaimLeader);
        Assert.Equal("new", (await ReadUntilServedAsync(rig, rig.ClaimLeader, key, snapshot, ct, 60_000)).Value);
        Assert.Equal(0, rig.Checker.IntentsReleased);

        rig.Cluster.UnblockAllLinks();
        hold.Release();
        await AssertOutcomeAsync(rig, handle, TransactionDecision.Commit, "new", ct, anchor, key);
    }

    /// <summary>
    /// The check aborted the transaction of an owner that no member can reach, and the finalize there ended with no result. The
    /// client that sends the commit again gets <c>Aborted</c> from another member and from the owner. With no client,
    /// the owner reads the abort at the anchor of its idle session and ends the session.
    /// </summary>
    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task AbortedOwner_AnswersAbortedToACommitSentAgain_AndEndsItsSessionWithNoClient(bool sendAgain)
    {
        using CancellationTokenSource cts = new(RunDeadline);
        CancellationToken ct = cts.Token;

        // The reap of an abandoned finalize would end the session too.
        await using Rig rig = await StartAsync(ct, static options => options.AbandonedFinalizeGraceMs = 0);

        string anchor = KeyOn(rig, AnchorPartition, "anchor"), key = KeyOn(rig, ClaimPartition, "two");
        await WriteAsync(rig, anchor, "old", ct);
        await WriteAsync(rig, key, "old", ct);
        TransactionHandle handle = await StageAsync(rig, "new", ct, anchor, key);

        Hold hold = new();
        rig.Finalizer.TestAfterStagedIntentClaimHook = (_, token) => hold.WaitAsync(token);
        Task<TransactionCommitAnswer> commit = CommitOnTheOwner(rig, handle, ct);
        await hold.Reached;
        rig.Finalizer.TestAfterStagedIntentClaimHook = null;

        // The Raft links of the owner are cut too. Its replica of the anchor partition would else show it the abort.
        rig.Cluster.IsolateNode(rig.Owner);

        Assert.Equal("old", (await ReadUntilServedAsync(rig, rig.ClaimLeader, key, Now(rig, rig.ClaimLeader), ct)).Value);

        hold.Fail();
        try
        {
            TransactionCommitAnswer first = await commit;
            output.WriteLine($"the commit answered {first.Type} {first.Refusal}: {first.Reason}");
        }
        catch (OperationCanceledException)
        {
            output.WriteLine("the commit was cancelled");
        }

        TransactionCoordinator owner = rig.Manager(rig.Owner).TransactionCoordinator;
        Assert.True(owner.HasSession(handle.TransactionId));
        rig.Cluster.UnblockAllLinks();

        if (sendAgain)
        {
            AssertNotCommitted(await CommitUntilAnsweredAsync(rig.Node(rig.ClaimLeader), handle, ct));
            AssertNotCommitted(await CommitUntilAnsweredAsync(rig.Node(rig.Owner), handle, ct));
        }

        await WaitUntilAsync(() => !owner.HasSession(handle.TransactionId), "the owner ends the session", ct);
        await AssertOutcomeAsync(rig, handle, TransactionDecision.Abort, "old", ct, anchor, key);
    }

    /// <summary>
    /// The record at the anchor of a claimed intent is a commit, or it is undecided inside its deadline, and the owner
    /// cannot be reached. The claim stays.
    /// </summary>
    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task ClaimWhoseRecordIsNoAbort_Stays_WhenTheOwnerIsCutOff(bool committed)
    {
        using CancellationTokenSource cts = new(RunDeadline);
        CancellationToken ct = cts.Token;

        await using Rig rig = await StartAsync(ct);

        string anchor = KeyOn(rig, AnchorPartition, "anchor"), key = KeyOn(rig, ClaimPartition, "two");
        await WriteAsync(rig, key, "old", ct);
        TransactionHandle handle = await StageAsync(rig, "new", ct, anchor, key);

        Hold hold = new();
        rig.Finalizer.TestAfterStagedIntentClaimHook = (_, token) => hold.WaitAsync(token);
        _ = CommitOnTheOwner(rig, handle, ct);
        await hold.Reached;

        HLCTimestamp commitTs = Now(rig, rig.AnchorLeader);
        List<TransactionParticipantRef> manifest = [new TransactionParticipantRef(key, KeyValueDurability.Persistent)];
        long hash = TransactionManifest.ComputeHash(handle.TransactionId, 1, anchor, commitTs, manifest);

        TransactionRecordStore scratch = new();
        scratch.Apply(new InitializeTransactionCommand(
            handle.TransactionId, 1, handle.CoordinatorKey, anchor, commitTs, commitTs + 600_000, hash, manifest, commitTs, commitTs));
        if (committed)
            scratch.Apply(new CommitTransactionCommand(handle.TransactionId, 1, hash, commitTs, commitTs));

        Assert.True(await rig.Manager(rig.AnchorLeader).KeyValues.ImportDurableTransactionStateToPartitionLeaderAsync(
            AnchorPartition, new List<TransactionRecord>(scratch.Snapshot()), [], ct));

        CutTheOwnerFromTheClaim(rig);

        HLCTimestamp snapshot = Now(rig, rig.ClaimLeader);
        await WaitUntilAsync(async () =>
        {
            (KeyValueResponseType type, _) = await rig.Node(rig.ClaimLeader).LocateAndTryGetValue(
                HLCTimestamp.Zero, key, -1, snapshot, KeyValueDurability.Persistent, ct);
            Assert.True(type is KeyValueResponseType.WaitingForReplication or KeyValueResponseType.MustRetry, $"the read answered {type}");
            return rig.Checker.Ended(OrphanedIntentCheckResult.LeftForRecord) >= 2;
        }, "two checks left the claim to the record", ct);

        Assert.Equal(0, rig.Checker.IntentsReleased);
        AssertClaimed(rig, key, anchor);
        hold.Fail();
    }

    /// <summary>
    /// The anchor is in a range that splits while a check runs, after the check read the route of the anchor: before it
    /// reads the record there, or before it proposes the abort. The old partition does not serve the read. It refuses the
    /// proposal too, which is fenced at the generation of the route. The claim stays, and the next check reads the new
    /// route and concludes.
    /// </summary>
    [Theory]
    [InlineData(nameof(IInterNodeCommunication.LookupTransactionRecord), LostSessionReasons.AnchorLeaderUnknown)]
    [InlineData(nameof(IInterNodeCommunication.DurableDecision), LostSessionReasons.AbortNotRecorded)]
    public async Task AnchorThatMovesDuringACheck_RefusesTheAbort_AndTheNextCheckConcludes(string movesBefore, string reason)
    {
        using CancellationTokenSource cts = new(RunDeadline);
        CancellationToken ct = cts.Token;

        await using Rig rig = await StartAsync(ct);
        await PlaceRangesAsync(rig, ct);

        const string anchor = Space + "/b";
        TransactionHandle handle = await StageAsync(rig, "new", ct, anchor, RangedKey);

        Hold hold = new();
        rig.Finalizer.TestAfterStagedIntentClaimHook = (_, token) => hold.WaitAsync(token);
        _ = CommitOnTheOwner(rig, handle, ct);
        await hold.Reached;

        // The claim on the anchor key ends with the leadership of its partition, so the split does not wait for it.
        await MoveLeaderAsync(rig.Cluster, AnchorPartition, rig.ClaimLeader, ct);
        await MoveLeaderAsync(rig.Cluster, AnchorPartition, rig.AnchorLeader, ct);

        AssertClaimed(rig, RangedKey, anchor);

        string checking = rig.Cluster.GetEndpoint(rig.ClaimLeader);
        int calls = 0;
        SplitOutcome? split = null;

        rig.Calls.BeforeCall = async (from, operation, token) =>
        {
            if (from != checking)
                return;

            // Only the question for the session fails. With cut links, the split could not copy to a new partition that
            // the owner leads.
            if (operation == nameof(IInterNodeCommunication.CompleteOperation))
                throw new KahunaServerException("the question for the session fails");

            if (operation == movesBefore && Interlocked.Increment(ref calls) == 1)
                split = await rig.Manager(rig.ClaimLeader).ForceSplitAtKeyAsync(Space, Space + "/ab", null, token);
        };

        HLCTimestamp snapshot = Now(rig, rig.ClaimLeader);
        (string? value, long servedAfterMs) = await ReadUntilServedAsync(rig, rig.ClaimLeader, RangedKey, snapshot, ct, 60_000);
        output.WriteLine($"the split ended with {split?.Status}, and the read was served after {servedAfterMs} ms");

        Assert.Equal("old", value);
        Assert.True(split is { IsSuccess: true }, $"the split ended with {split?.Status} {split?.Detail}");
        Assert.Equal(1, rig.Checker.Ended(OrphanedIntentCheckResult.Unknown));
        await AssertReleasedAsync(rig, 1, ct);
        Assert.Contains(reason, Assert.Single(recorder.Containing($"Write intent on {RangedKey} ")).Message, StringComparison.Ordinal);
        Assert.Equal(TransactionDecision.Abort, rig.RecordOn(rig.ClaimLeader, handle.TransactionId)?.Decision);

        rig.Calls.BeforeCall = null;
        hold.Release();
        AssertNotCommitted(await CommitUntilAnsweredAsync(rig.Node(rig.Owner), handle, ct));
        await AssertOutcomeAsync(rig, handle, TransactionDecision.Abort, "old", ct, anchor, RangedKey);
    }

    private static async Task WaitUntilAsync(Func<Task<bool>> condition, string what, CancellationToken ct, int timeoutMs = 30_000)
    {
        long deadline = Environment.TickCount64 + timeoutMs;

        while (!await condition())
        {
            Assert.True(Environment.TickCount64 < deadline, $"not in time: {what}");
            await Task.Delay(RetryPause, ct);
        }
    }

    // ── the log lines ───────────────────────────────────────────────────────────

    /// <summary>
    /// The leader of the claimed key can reach neither the owner nor the leader of the anchor, so its checks end with no
    /// result. One warning names the key, the transaction and the anchor, however many checks run. When the anchor
    /// answers again, the claim is dropped, and the line of the drop names the owner that gave no answer.
    /// </summary>
    [Fact]
    public async Task ChecksWithNoResult_LogOneWarning_AndTheDropNamesTheUnansweredMember()
    {
        using CancellationTokenSource cts = new(RunDeadline);
        CancellationToken ct = cts.Token;

        using MetricCapture checks = new("result", IntentChecksInstrument);
        await using Rig rig = await StartAsync(ct);

        string anchor = KeyOn(rig, AnchorPartition, "anchor"), key = KeyOn(rig, ClaimPartition, "two");
        await WriteAsync(rig, key, "old", ct);
        TransactionHandle handle = await StageAsync(rig, "new", ct, anchor, key);

        Hold hold = new();
        rig.Finalizer.TestAfterStagedIntentClaimHook = (_, token) => hold.WaitAsync(token);
        _ = CommitOnTheOwner(rig, handle, ct);
        await hold.Reached;

        CutTheOwnerFromTheClaim(rig);
        string claimEndpoint = rig.Cluster.GetEndpoint(rig.ClaimLeader), anchorEndpoint = rig.Cluster.GetEndpoint(rig.AnchorLeader);
        rig.Cluster.InterNode.BlockLink(claimEndpoint, anchorEndpoint);

        HLCTimestamp snapshot = Now(rig, rig.ClaimLeader);
        await WaitUntilAsync(async () =>
        {
            await rig.Node(rig.ClaimLeader).LocateAndTryGetValue(HLCTimestamp.Zero, key, -1, snapshot, KeyValueDurability.Persistent, ct);
            return rig.Checker.Ended(OrphanedIntentCheckResult.Unknown) >= 2;
        }, "two checks ended with no result", ct);

        (LogLevel level, string stays) = Assert.Single(recorder.Containing($"Write intent on {key} "));
        output.WriteLine(stays);
        Assert.Equal(LogLevel.Warning, level);
        Assert.Contains(handle.TransactionId.ToString(), stays, StringComparison.Ordinal);
        Assert.Contains($"{rig.Cluster.GetEndpoint(rig.Owner)} (failed at once)", stays, StringComparison.Ordinal);
        Assert.Contains(anchor, stays, StringComparison.Ordinal);

        rig.Cluster.InterNode.UnblockLink(claimEndpoint, anchorEndpoint);
        Assert.Equal("old", (await ReadUntilServedAsync(rig, rig.ClaimLeader, key, snapshot, ct, 20_000)).Value);

        await AssertReleasedAsync(rig, 1, ct);
        (_, string dropped) = Assert.Single(recorder.Containing($"Claimed write intent on {key} "));
        output.WriteLine(dropped);
        Assert.Contains($"{rig.Cluster.GetEndpoint(rig.Owner)} (failed at once)", dropped, StringComparison.Ordinal);
        Assert.Contains(anchor, dropped, StringComparison.Ordinal);
        Assert.Single(recorder.Containing($"Write intent on {key} "));

        // The instrument is the one of the process, so tests that run at the same time can add to it.
        Assert.True(checks.Total(IntentChecksInstrument, "released_with_unanswered_peer") >= 1);

        hold.Fail();
    }

    private const string IntentChecksInstrument = "kahuna.kv.orphaned_intent_checks";

    /// <summary>
    /// A point lock of a session has no record to read, so only the answer of its owner ends the check. The owner is
    /// silent and alive. The lock stays, and one warning names the owner and says that it was silent.
    /// </summary>
    [Fact]
    public async Task LockOfASilentOwner_Stays_AndOneWarningNamesTheOwner()
    {
        using CancellationTokenSource cts = new(RunDeadline);
        CancellationToken ct = cts.Token;

        await using Rig rig = await StartAsync(ct);

        string key = KeyOn(rig, ClaimPartition, "locked");
        TransactionHandle holder = await StageAsync(rig, "new", ct, KeyOn(rig, AnchorPartition, "anchor"));
        Assert.Equal(KeyValueResponseType.Locked, (await LockAsync(rig.Node(rig.Owner), holder, key, ct)).Type);

        (KeyValueResponseType started, TransactionHandle contender) = await rig.Node(rig.ClaimLeader).LocateAndStartTransaction(
            new KeyValueTransactionOptions { CoordinatorPartitionId = ClaimPartition, Locking = KeyValueTransactionLocking.Pessimistic, Timeout = 60_000 }, ct);
        Assert.Equal(KeyValueResponseType.Set, started);

        rig.Calls.Endpoint = rig.Cluster.GetEndpoint(rig.Owner);

        await WaitUntilAsync(async () =>
        {
            (KeyValueResponseType type, HLCTimestamp blockedBy) = await LockAsync(rig.Node(rig.ClaimLeader), contender, key, ct);
            Assert.Equal(KeyValueResponseType.AlreadyLocked, type);
            Assert.Equal(holder.TransactionId, blockedBy);
            return rig.Checker.Ended(OrphanedIntentCheckResult.Unknown) >= 2;
        }, "two checks ended with no result", ct);

        Assert.Equal(0, rig.Checker.IntentsReleased);

        string stays = Assert.Single(recorder.Containing($"Write intent on {key} ")).Message;
        output.WriteLine(stays);
        Assert.Contains(holder.TransactionId.ToString(), stays, StringComparison.Ordinal);
        Assert.Contains($"{rig.Cluster.GetEndpoint(rig.Owner)} (silent for ", stays, StringComparison.Ordinal);
    }

    private static async Task<(KeyValueResponseType Type, HLCTimestamp Holder)> LockAsync(IKahuna node, TransactionHandle handle, string key, CancellationToken ct)
    {
        (KeyValueResponseType type, _, _, HLCTimestamp holder) = await node.LocateAndTryAcquireExclusiveLock(
            handle.TransactionId, key, 0, KeyValueDurability.Persistent, ct,
            coordinatorKey: handle.CoordinatorKey, operationId: TransactionOperationId.NewRandom());

        return (type, holder);
    }
}
