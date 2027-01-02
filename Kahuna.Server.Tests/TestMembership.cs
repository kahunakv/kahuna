
using Kahuna.Server.KeyValues.Writes;
using Kahuna.Server.KeyValues.Data;
using System.Text;
using Kahuna.Server.Communication.Internode;
using Kahuna.Server.KeyValues;
using Kahuna.Server.KeyValues.Transactions.Data;
using Kahuna.Server.Locks;
using Kahuna.Server.Locks.Data;
using Kahuna.Shared.Communication.Rest;
using Kahuna.Shared.KeyValue;
using Kahuna.Shared.Locks;
using Kahuna.Shared.Sequences;
using Kommander;
using Kommander.Communication;
using Kommander.Communication.Memory;
using Kommander.Data;
using Kommander.Discovery;
using Kommander.System;
using Kommander.Time;
using Kommander.WAL;
using Kommander.WAL.IO;
using Microsoft.Extensions.Logging;

namespace Kahuna.Server.Tests;

public sealed class TestMembership : BaseCluster
{
    private static readonly string[] ThreeNodePeers = ["localhost:8001", "localhost:8002", "localhost:8003"];
    private static readonly string[] SingleSeed = ["localhost:8001"];

    private readonly ILogger<IRaft> raftLogger;
    private readonly ILogger<IKahuna> kahunaLogger;

    public TestMembership(ITestOutputHelper outputHelper)
    {
        ILoggerFactory loggerFactory = TestLogFactory.Create(outputHelper);
        raftLogger = loggerFactory.CreateLogger<IRaft>();
        kahunaLogger = loggerFactory.CreateLogger<IKahuna>();
    }

    [Theory, CombinatorialData]
    public async Task NewVoterJoins_ServesAllPartitions(
        [CombinatorialValues("memory")] string walStorage,
        [CombinatorialValues(3)] int partitions)
    {
        (IRaft raft1, IRaft raft2, IRaft raft3,
         IKahuna kahuna1, IKahuna kahuna2, IKahuna kahuna3,
         InMemoryCommunication raftComm,
         MemoryInterNodeCommmunication interNodeComm) =
            await AssembleThreeNodeClusterFull(walStorage, partitions, raftLogger, kahunaLogger);

        try
        {
            (IRaft raft4, IKahuna kahuna4) = BuildNode(interNodeComm, raftComm, walStorage,
                nodeId: 4, port: 8004,
                peers: ThreeNodePeers,
                raftLogger, kahunaLogger);

            raftComm.SetNodes(new Dictionary<string, IRaft>
            {
                { "localhost:8001", raft1 },
                { "localhost:8002", raft2 },
                { "localhost:8003", raft3 },
                { "localhost:8004", raft4 }
            });
            interNodeComm.SetNodes(new Dictionary<string, IKahuna>
            {
                { "localhost:8001", kahuna1 },
                { "localhost:8002", kahuna2 },
                { "localhost:8003", kahuna3 },
                { "localhost:8004", kahuna4 }
            });

            // Wait for stable system-partition (P0) leadership before joining: promotion of the
            // new Learner to Voter is driven by the P0 leader, and the fast 50–150 ms election
            // timers can otherwise churn leadership and stall promotion past JoinCluster's 60 s
            // ceiling. Settling P0 first removes that race.
            await raft1.WaitForLeaderStableAsync(0, TimeSpan.FromMilliseconds(500),
                TestContext.Current.CancellationToken);

            // JoinCluster(seeds) blocks until node4 is promoted to Voter.
            await raft4.JoinCluster(SingleSeed, TestContext.Current.CancellationToken);

            Assert.Equal(ClusterMemberRole.Voter, raft4.LocalRole);

            for (int p = 1; p <= partitions; p++)
            {
                string key = $"e1-p{p}-{Guid.NewGuid():N}";
                byte[] value = Encoding.UTF8.GetBytes($"v{p}");

                (KeyValueResponseType setType, _, _) = await kahuna4.LocateAndTrySetKeyValue(
                    HLCTimestamp.Zero, key, value, null, -1, KeyValueFlags.Set, 0,
                    KeyValueDurability.Ephemeral, TestContext.Current.CancellationToken);
                Assert.Equal(KeyValueResponseType.Set, setType);

                (KeyValueResponseType getType, ReadOnlyKeyValueEntry? entry) = await kahuna4.LocateAndTryGetValue(
                    HLCTimestamp.Zero, key, -1, HLCTimestamp.Zero,
                    KeyValueDurability.Ephemeral, TestContext.Current.CancellationToken);
                Assert.Equal(KeyValueResponseType.Get, getType);
                Assert.NotNull(entry);
                Assert.Equal(value, entry.Value);
            }

            await LeaveClusterSingle(raft4);
        }
        finally
        {
            await LeaveCluster(raft1, raft2, raft3);
        }
    }

    [Theory, CombinatorialData]
    public async Task GracefulLeave_ShrinksRosterAndClusterServesRequests(
        [CombinatorialValues("memory")] string walStorage,
        [CombinatorialValues(3)] int partitions)
    {
        (IRaft raft1, IRaft raft2, IRaft raft3,
         IKahuna kahuna1, IKahuna kahuna2, IKahuna _) =
            await AssembleThreNodeCluster(walStorage, partitions, raftLogger, kahunaLogger);

        try
        {
            await WaitForSeededRosterAsync(raft1, raft2, raft3);

            long versionBefore = Math.Max(
                raft1.GetMembership().MembershipVersion,
                raft2.GetMembership().MembershipVersion);

            await raft3.LeaveCluster(dispose: false, TestContext.Current.CancellationToken);

            await WaitUntilAsync(() =>
            {
                ClusterMembership m = raft1.GetMembership();
                return m.MembershipVersion > versionBefore
                    && m.Members.Count(x =>
                        x.Role != ClusterMemberRole.Leaving &&
                        x.Role != ClusterMemberRole.NotMember) == 2;
            }, timeoutMs: 30_000);

            ClusterMembership after = raft1.GetMembership();
            Assert.DoesNotContain(after.Members, m =>
                m.Endpoint == "localhost:8003" && m.Role == ClusterMemberRole.Voter);

            string key = $"e2-{Guid.NewGuid():N}";
            byte[] value = Encoding.UTF8.GetBytes("after-leave");

            // The departed node may still be the key partition's cached leader until the
            // survivors' re-election completes; a set in that window is answered MustRetry (the
            // retryable leader-change contract), not served. Each survivor learns the new leader
            // independently, so the reader's view can lag the writer's — wait for BOTH survivors
            // to agree on a surviving leader (resolved with the same routing the locator applies)
            // before the un-retried asserts.
            int keyPartition = new Kahuna.Server.KeyValues.Ranges.DataPartitionRouter(raft1).Locate(key);
            await WaitUntilAsync(async () =>
            {
                string leader1 = await raft1.WaitForLeader(keyPartition, TestContext.Current.CancellationToken);
                string leader2 = await raft2.WaitForLeader(keyPartition, TestContext.Current.CancellationToken);
                return leader1 == leader2 && leader1 is "localhost:8001" or "localhost:8002";
            }, timeoutMs: 30_000);

            (KeyValueResponseType type, _, _) = await kahuna1.LocateAndTrySetKeyValue(
                HLCTimestamp.Zero, key, value, null, -1, KeyValueFlags.Set, 0,
                KeyValueDurability.Ephemeral, TestContext.Current.CancellationToken);
            Assert.Equal(KeyValueResponseType.Set, type);

            (KeyValueResponseType getType, ReadOnlyKeyValueEntry? entry) = await kahuna2.LocateAndTryGetValue(
                HLCTimestamp.Zero, key, -1, HLCTimestamp.Zero,
                KeyValueDurability.Ephemeral, TestContext.Current.CancellationToken);
            Assert.Equal(KeyValueResponseType.Get, getType);
            Assert.NotNull(entry);
        }
        finally
        {
            await LeaveClusterSingle(raft1);
            await LeaveClusterSingle(raft2);
            try { await LeaveClusterSingle(raft3); } catch { }
        }
    }

    [Theory, CombinatorialData]
    public async Task SwimEviction_KilledNode_RemovedFromRoster(
        [CombinatorialValues("memory")] string walStorage,
        [CombinatorialValues(3)] int partitions)
    {
        (IRaft raft1, IRaft raft2, IRaft raft3,
         IKahuna kahuna1, IKahuna _, IKahuna _,
         InMemoryCommunication raftComm,
         MemoryInterNodeCommmunication _2) =
            await AssembleSwimCluster(walStorage, partitions, raftLogger, kahunaLogger,
                pingIntervalMs: 200, pingTimeoutMs: 100,
                suspicionTimeoutMs: 400, deadMemberEvictionGraceMs: 300,
                updateNodesIntervalMs: 300);

        try
        {
            raftComm.PartitionNode("localhost:8003");

            await WaitUntilAsync(() =>
                raft1.GetMembership().Members.All(x => x.Endpoint != "localhost:8003"),
                timeoutMs: 30_000);

            string key = $"e3-{Guid.NewGuid():N}";
            (KeyValueResponseType type, _, _) = await kahuna1.LocateAndTrySetKeyValue(
                HLCTimestamp.Zero, key, Encoding.UTF8.GetBytes("alive"), null, -1,
                KeyValueFlags.Set, 0, KeyValueDurability.Ephemeral,
                TestContext.Current.CancellationToken);
            Assert.Equal(KeyValueResponseType.Set, type);

            ClusterMembership roster = raft1.GetMembership();
            Assert.Contains(roster.Members, m =>
                m.Endpoint == "localhost:8001" && m.Role == ClusterMemberRole.Voter);
            Assert.Contains(roster.Members, m =>
                m.Endpoint == "localhost:8002" && m.Role == ClusterMemberRole.Voter);
        }
        finally
        {
            raftComm.HealPartition("localhost:8003");
            await LeaveClusterSingle(raft1);
            await LeaveClusterSingle(raft2);
            try { await LeaveClusterSingle(raft3); } catch { }
        }
    }

    [Theory, CombinatorialData]
    public async Task RangeRouting_StableAcrossMembershipChange(
        [CombinatorialValues("memory")] string walStorage,
        [CombinatorialValues(3)] int partitions)
    {
        (IRaft raft1, IRaft raft2, IRaft raft3,
         IKahuna kahuna1, IKahuna kahuna2, IKahuna kahuna3,
         InMemoryCommunication raftComm,
         MemoryInterNodeCommmunication interNodeComm) =
            await AssembleThreeNodeClusterFull(walStorage, partitions, raftLogger, kahunaLogger);

        try
        {
            // Write 4 keys spread across key-spaces so they land on different partitions.
            // Use a prefix-namespaced pattern so DataPartitionRouter hashes on the prefix.
            string[] keys = new[] { "e4:alpha/row1", "e4:beta/row2", "e4:gamma/row3", "e4:delta/row4" };
            Dictionary<string, byte[]> written = new();

            foreach (string key in keys)
            {
                byte[] value = Encoding.UTF8.GetBytes($"val-{key}");
                written[key] = value;

                (KeyValueResponseType type, _, _) = await kahuna1.LocateAndTrySetKeyValue(
                    HLCTimestamp.Zero, key, value, null, -1, KeyValueFlags.Set, 0,
                    KeyValueDurability.Persistent, TestContext.Current.CancellationToken);
                Assert.Equal(KeyValueResponseType.Set, type);
            }

            (IRaft raft4, IKahuna kahuna4) = BuildNode(interNodeComm, raftComm, walStorage,
                nodeId: 4, port: 8004,
                peers: ThreeNodePeers,
                raftLogger, kahunaLogger);

            raftComm.SetNodes(new Dictionary<string, IRaft>
            {
                { "localhost:8001", raft1 }, { "localhost:8002", raft2 },
                { "localhost:8003", raft3 }, { "localhost:8004", raft4 }
            });
            interNodeComm.SetNodes(new Dictionary<string, IKahuna>
            {
                { "localhost:8001", kahuna1 }, { "localhost:8002", kahuna2 },
                { "localhost:8003", kahuna3 }, { "localhost:8004", kahuna4 }
            });

            // Settle P0 leadership before joining so the Learner→Voter promotion is not racing
            // an in-progress election (see NewVoterJoins_ServesAllPartitions for why the fast
            // timers make this necessary).
            await raft1.WaitForLeaderStableAsync(0, TimeSpan.FromMilliseconds(500),
                TestContext.Current.CancellationToken);

            // JoinCluster(seeds) blocks until node4 is promoted to Voter.
            await raft4.JoinCluster(SingleSeed, TestContext.Current.CancellationToken);

            // Read every pre-join key through node4. The values were committed (Persistent)
            // before the join, so they must be routed to — and served from — the owning
            // partition regardless of the membership change. A freshly-promoted Voter may still
            // be a few entries behind in its applied state (promotion only requires being within
            // LearnerPromotionLag and stable for a short window — not fully caught up), so poll
            // until node4 has applied every pre-join write, THEN assert the values. That way a
            // genuine routing error (a key present with the wrong value) still fails hard, while
            // transient catch-up lag does not flake the test.
            Dictionary<string, ReadOnlyKeyValueEntry> readBack = new();
            await WaitUntilAsync(async () =>
            {
                readBack.Clear();
                foreach (string key in keys)
                {
                    (KeyValueResponseType gt, ReadOnlyKeyValueEntry? e) = await kahuna4.LocateAndTryGetValue(
                        HLCTimestamp.Zero, key, -1, HLCTimestamp.Zero,
                        KeyValueDurability.Persistent, TestContext.Current.CancellationToken);
                    if (gt != KeyValueResponseType.Get || e is null)
                        return false;
                    readBack[key] = e;
                }
                return true;
            }, timeoutMs: 30_000);

            foreach (string key in keys)
                Assert.Equal(written[key], readBack[key].Value);

            // Reverse direction: a write issued through the freshly-joined node must be
            // routed to the owning partition and be visible from an original node — proving
            // the new voter routes/owns ranges both ways across the membership change.
            string newKey = $"e4-new-{Guid.NewGuid():N}";
            byte[] newValue = Encoding.UTF8.GetBytes("through-node4");

            (KeyValueResponseType newSetType, _, _) = await kahuna4.LocateAndTrySetKeyValue(
                HLCTimestamp.Zero, newKey, newValue, null, -1, KeyValueFlags.Set, 0,
                KeyValueDurability.Persistent, TestContext.Current.CancellationToken);
            Assert.Equal(KeyValueResponseType.Set, newSetType);

            (KeyValueResponseType newGetType, ReadOnlyKeyValueEntry? newEntry) = await kahuna1.LocateAndTryGetValue(
                HLCTimestamp.Zero, newKey, -1, HLCTimestamp.Zero,
                KeyValueDurability.Persistent, TestContext.Current.CancellationToken);
            Assert.Equal(KeyValueResponseType.Get, newGetType);
            Assert.NotNull(newEntry);
            Assert.Equal(newValue, newEntry.Value);

            await LeaveClusterSingle(raft4);
        }
        finally
        {
            await LeaveCluster(raft1, raft2, raft3);
        }
    }

    [Theory, CombinatorialData]
    public async Task StopWithoutLeave_DoesNotShrinkRoster(
        [CombinatorialValues("memory")] string walStorage,
        [CombinatorialValues(3)] int partitions)
    {
        (IRaft raft1, IRaft raft2, IRaft raft3,
         IKahuna kahuna1, IKahuna kahuna2, IKahuna _) =
            await AssembleThreNodeCluster(walStorage, partitions, raftLogger, kahunaLogger);

        try
        {
            ClusterMembership before = raft1.GetMembership();
            long versionBefore = before.MembershipVersion;
            int memberCountBefore = before.Members.Count(m =>
                m.Role != ClusterMemberRole.Leaving && m.Role != ClusterMemberRole.NotMember);

            // Stop node3 WITHOUT calling LeaveCluster — GracefulLeaveOnShutdown is off (the default).
            ((IDisposable)raft3).Dispose();

            // Brief pause for in-flight messages to drain; short enough to stay well below
            // the SWIM eviction window (separate mechanism, not triggered here).
            await Task.Delay(500, TestContext.Current.CancellationToken);

            ClusterMembership after = raft1.GetMembership();

            // Roster must be unchanged: no RemoveMember was committed.
            Assert.Equal(versionBefore, after.MembershipVersion);
            Assert.Equal(memberCountBefore, after.Members.Count(m =>
                m.Role != ClusterMemberRole.Leaving && m.Role != ClusterMemberRole.NotMember));

            // node3 is still listed as a Voter — a restart does not self-evict.
            Assert.Contains(after.Members, m =>
                m.Endpoint == "localhost:8003" && m.Role == ClusterMemberRole.Voter);

            // Surviving nodes still serve requests.
            string key = $"e6-{Guid.NewGuid():N}";
            byte[] value = Encoding.UTF8.GetBytes("still-alive");

            // The dead node may still be the key partition's cached leader on either survivor
            // until re-election completes — and each survivor learns the new leader independently,
            // so the writer's view settling says nothing about the reader's (a get routed on the
            // stale view forwards to the dead node and answers MustRetry, the retryable
            // leader-change contract). "Still serve requests" means serving once elections settle:
            // wait for BOTH survivors to agree on a surviving leader before the un-retried asserts.
            int keyPartition = new Kahuna.Server.KeyValues.Ranges.DataPartitionRouter(raft1).Locate(key);
            await WaitUntilAsync(async () =>
            {
                string leader1 = await raft1.WaitForLeader(keyPartition, TestContext.Current.CancellationToken);
                string leader2 = await raft2.WaitForLeader(keyPartition, TestContext.Current.CancellationToken);
                return leader1 == leader2 && leader1 is "localhost:8001" or "localhost:8002";
            }, timeoutMs: 30_000);

            (KeyValueResponseType type, _, _) = await kahuna1.LocateAndTrySetKeyValue(
                HLCTimestamp.Zero, key, value, null, -1, KeyValueFlags.Set, 0,
                KeyValueDurability.Ephemeral, TestContext.Current.CancellationToken);
            Assert.Equal(KeyValueResponseType.Set, type);

            (KeyValueResponseType getType, ReadOnlyKeyValueEntry? entry) = await kahuna2.LocateAndTryGetValue(
                HLCTimestamp.Zero, key, -1, HLCTimestamp.Zero,
                KeyValueDurability.Ephemeral, TestContext.Current.CancellationToken);
            Assert.Equal(KeyValueResponseType.Get, getType);
            Assert.NotNull(entry);
        }
        finally
        {
            // raft3 is already disposed. Direct-dispose raft1 and raft2 to avoid
            // the graceful-leave timeout cascade (raft2 can't commit RemoveMember
            // without a quorum once raft3 is gone).
            try { ((IDisposable)raft1).Dispose(); } catch { }
            try { ((IDisposable)raft2).Dispose(); } catch { }
            try { ((IDisposable)raft3).Dispose(); } catch { }
        }
    }

    [Fact]
    public async Task CompactionFloorJoin_SurfacesClearError()

    {
        var throwMsg = "RaftManager.JoinCluster: promotion permanently blocked — partition 1 learner start index 1 is below the WAL compaction floor 500";
        var stubRaft = new FailingJoinStubRaft(new InvalidOperationException(throwMsg));

        var opts = new KahunaCommandLineOptions
        {
            RaftJoinExisting = true,
            InitialCluster = new[] { "localhost:8001" }
        };

        var svc = new Kahuna.Services.ReplicationService(
            new NoopStubKahuna(), stubRaft, opts, raftLogger);

        // BackgroundService.StartAsync may return Task.CompletedTask before the async
        // state machine finishes (xunit SynchronizationContext defers continuations).
        // Call ExecuteAsync directly via reflection to observe the rethrow without the
        // BackgroundService hosting layer in the way.
        var executeMethod = svc.GetType().GetMethod(
            "ExecuteAsync",
            System.Reflection.BindingFlags.NonPublic | System.Reflection.BindingFlags.Instance)!;
        var executeTask = (Task)executeMethod.Invoke(svc, [CancellationToken.None])!;

        var ex = await Assert.ThrowsAsync<InvalidOperationException>(() => executeTask);

        Assert.Contains("permanently blocked", ex.Message, StringComparison.OrdinalIgnoreCase);
    }

    [Fact]
    public async Task UnitLeaveTimeout_StopAsync_IsNonFatal()
    {
        // Timeout path: StopAsync catches OperationCanceledException and completes normally.
        var opts = new KahunaCommandLineOptions { RaftGracefulLeaveOnShutdown = true };
        var svc = new Kahuna.Services.ReplicationService(
            new NoopStubKahuna(),
            new ControllableLeaveStubRaft(Task.FromCanceled(new CancellationToken(canceled: true))),
            opts, raftLogger);
        await svc.StopAsync(CancellationToken.None);
    }

    [Fact]
    public async Task UnitMembershipChanged_LogsOncePerAdvance()
    {
        // The OnMembershipChanged handler emits exactly one Information log per advance and
        // is synchronous (copy-and-return — does not block the coordinator loop).
        var captureLogger = new CaptureLogger();
        var stubRaft = new ControllableLeaveStubRaft(Task.CompletedTask);
        var opts = new KahunaCommandLineOptions();
        var svc = new Kahuna.Services.ReplicationService(
            new NoopStubKahuna(), stubRaft, opts, captureLogger);

        // ExecuteAsync registers raft.OnMembershipChanged += OnMembershipChanged,
        // then calls JoinCluster (returns immediately from the stub) and returns.
        var executeMethod = svc.GetType().GetMethod(
            "ExecuteAsync",
            System.Reflection.BindingFlags.NonPublic | System.Reflection.BindingFlags.Instance)!;
        await (Task)executeMethod.Invoke(svc, [CancellationToken.None])!;

        // Two distinct version advances.
        var m1 = new ClusterMembership { MembershipVersion = 1 };
        m1.Members.Add(new ClusterMember { Endpoint = "localhost:9998", NodeId = 98, Role = ClusterMemberRole.Voter, JoinedVersion = 1 });
        stubRaft.FireMembershipChanged(m1);

        var m2 = new ClusterMembership { MembershipVersion = 2 };
        m2.Members.Add(new ClusterMember { Endpoint = "localhost:9998", NodeId = 98, Role = ClusterMemberRole.Voter, JoinedVersion = 1 });
        stubRaft.FireMembershipChanged(m2);

        // Exactly one Information log entry per advance (two total).
        Assert.Equal(2, captureLogger.InfoCount);
    }

    [Theory, CombinatorialData]
    public async Task VoterLimitBoundary_LastVoterLeaveRefused_NonFatal(
        [CombinatorialValues("memory")] string walStorage,
        [CombinatorialValues(3)] int partitions)
    {
        (IRaft raft1, IRaft raft2, IRaft raft3,
         IKahuna _, IKahuna _, IKahuna _) =
            await AssembleThreNodeCluster(walStorage, partitions, raftLogger, kahunaLogger);

        try
        {
            await WaitForSeededRosterAsync(raft1, raft2, raft3);

            // 3→2: graceful leave must be committed (MembershipVersion advances).
            long v0 = raft1.GetMembership().MembershipVersion;
            await raft3.LeaveCluster(dispose: false, TestContext.Current.CancellationToken);

            await WaitUntilAsync(() =>
            {
                ClusterMembership m = raft1.GetMembership();
                return m.MembershipVersion > v0
                    && m.Members.Count(x => x.Role == ClusterMemberRole.Voter) == 2;
            }, timeoutMs: 30_000);

            long v1 = raft1.GetMembership().MembershipVersion;
            Assert.True(v1 > v0);

            // 2→1: permitted — stays above the zero-voter floor.
            await raft2.LeaveCluster(dispose: false, TestContext.Current.CancellationToken);

            await WaitUntilAsync(() =>
            {
                ClusterMembership m = raft1.GetMembership();
                return m.MembershipVersion > v1
                    && m.Members.Count(x => x.Role == ClusterMemberRole.Voter) == 1;
            }, timeoutMs: 30_000);

            long v2 = raft1.GetMembership().MembershipVersion;
            Assert.True(v2 > v1);

            // 1→0: InsufficientVoters — Kommander absorbs the refusal inside LeaveCluster,
            // which must return without throwing (non-fatal shutdown path).
            long vBefore = raft1.GetMembership().MembershipVersion;
            await raft1.LeaveCluster(dispose: false, TestContext.Current.CancellationToken);

            // No RemoveMember was committed: version unchanged, node1 still a Voter.
            ClusterMembership after = raft1.GetMembership();
            Assert.Equal(vBefore, after.MembershipVersion);
            Assert.Contains(after.Members, m =>
                m.Endpoint == "localhost:8001" && m.Role == ClusterMemberRole.Voter);
        }
        finally
        {
            try { ((IDisposable)raft1).Dispose(); } catch { }
            try { ((IDisposable)raft2).Dispose(); } catch { }
            try { ((IDisposable)raft3).Dispose(); } catch { }
        }
    }

    // stubs

    private sealed class ControllableLeaveStubRaft : IRaft
    {
        private readonly Task leaveTask;
        private Action<ClusterMembership>? membershipHandlers;

        public ControllableLeaveStubRaft(Task leaveTask) { this.leaveTask = leaveTask; }

        public void FireMembershipChanged(ClusterMembership membership)
            => membershipHandlers?.Invoke(membership);

        public Task LeaveCluster(bool dispose = false, CancellationToken cancellationToken = default) => leaveTask;
        public Task<LeaveClusterResult> RequestLeaveAsync(CancellationToken cancellationToken = default) => Task.FromResult(new LeaveClusterResult(LeaveClusterOutcome.NotInitialized, 0));
        public Task JoinCluster(IEnumerable<string> seeds, CancellationToken ct = default) => Task.CompletedTask;
        public Task JoinCluster(CancellationToken ct = default) => Task.CompletedTask;

        public RaftConfiguration Configuration { get; } = new() { Host = "localhost", Port = 9998 };
        public string GetLocalEndpoint() => "localhost:9998";
        public ClusterMemberRole LocalRole => ClusterMemberRole.Voter;
        public ClusterMembership GetMembership() => new();

        public event Func<int, RaftLog, Task<bool>>? OnLogRestored { add { } remove { } }
        public event Func<int, RaftLog, Task<bool>>? OnReplicationReceived { add { } remove { } }
        public event Action<int, RaftLog>? OnReplicationError { add { } remove { } }
        public event Action<ClusterMembership>? OnMembershipChanged
        {
            add => membershipHandlers += value;
            remove => membershipHandlers -= value;
        }
        public event Action<int>? OnRestoreStarted { add { } remove { } }
        public event Action<int>? OnRestoreFinished { add { } remove { } }
        public event Func<int, string, Task<bool>>? OnLeaderChanged { add { } remove { } }
        public event Func<int, long, Task>? OnLeadershipLost { add { } remove { } }
        public event Action<IReadOnlyList<RaftPartitionRange>>? OnPartitionMapChanged { add { } remove { } }

        public bool Joined => false;
        public bool IsInitialized => false;
        public IWAL WalAdapter => null!;
        public ICommunication Communication => null!;
        public IDiscovery Discovery => null!;
        public HybridLogicalClock HybridLogicalClock => null!;
        public IRaftReadScheduler ReadScheduler => null!;
        public IRaftWalScheduler WalScheduler => null!;

        public IReadOnlyList<RaftPartitionRange> GetPartitionMap() => Array.Empty<RaftPartitionRange>();
        public int GetPartitionKey(string partitionKey) => 0;
        public int GetPrefixPartitionKey(string prefixPartitionKey) => 0;
        public long GetPartitionGeneration(int partitionId) => 0;
        public long GetPartitionTerm(int partitionId) => -1;
        public ValueTask<long?> GetFollowerLagAsync(int partitionId, string followerEndpoint) => ValueTask.FromResult<long?>(null);
        public ValueTask<bool> AmILeaderQuick(int partitionId) => ValueTask.FromResult(false);
        public ValueTask<bool> AmILeader(int partitionId, CancellationToken cancellationToken) => ValueTask.FromResult(false);
        public ValueTask<bool> ConfirmLeadershipAsync(int partitionId, CancellationToken cancellationToken = default) => ValueTask.FromResult(false);
        public ValueTask<bool> ConfirmLocalApplicationAsync(int partitionId, CancellationToken cancellationToken = default) => throw new NotImplementedException();
        public IReadOnlyList<Kommander.System.RaftReplica> GetPartitionReplicas(int partitionId) => throw new NotImplementedException();
        public int GetEffectiveReplicationFactor(int partitionId) => throw new NotImplementedException();
        public Task<Kommander.Data.RaftPartitionLifecycleResult> SetReplicationFactorAsync(int partitionId, int replicationFactor, CancellationToken ct = default) => throw new NotImplementedException();
        public ValueTask<string> WaitForLeader(int partitionId, CancellationToken cancellationToken) => ValueTask.FromResult(string.Empty);
        public ValueTask<string> WaitForLeaderStableAsync(int partitionId, TimeSpan minStableFor, CancellationToken cancellationToken = default) => ValueTask.FromResult(string.Empty);
        public ValueTask<string> WaitForLeaderStableAsync(int partitionId, TimeSpan minStableFor, TimeSpan timeout, CancellationToken cancellationToken = default) => ValueTask.FromResult(string.Empty);
        public Task UpdateNodes() => Task.CompletedTask;
        public IList<RaftNode> GetNodes() => Array.Empty<RaftNode>();
        public HLCTimestamp GetLastNodeActivity(string endpoint) => HLCTimestamp.Zero;
        public IReadOnlyList<string> GetActiveNodes(TimeSpan within) => Array.Empty<string>();
        public Task Handshake(HandshakeRequest request) => Task.CompletedTask;
        public void RequestVote(RequestVotesRequest request) { }
        public void Vote(VoteRequest request) { }
        public void AppendLogs(AppendLogsRequest request) { }
        public void CompleteAppendLogs(CompleteAppendLogsRequest request) { }
        public void SetMinRetainIndex(int partitionId, long index) { }
        public IDisposable AcquireRetentionHold(int partitionId, long index) => NoopDisposable.Instance;
        public int GetLocalNodeId() => 98;
        public string GetLocalNodeName() => "stub-e7";
        public void RegisterStateMachineTransfer(IRaftStateMachineTransfer? transfer) { }

        public void RegisterSystemStateTransfer(IRaftSystemStateTransfer? transfer) { }
        public Task<RaftReplicationResult> ReplicateLogs(int partitionId, string type, byte[] data, bool autoCommit = true, long expectedGeneration = 0, long expectedTerm = 0, CancellationToken cancellationToken = default) => throw new NotImplementedException();
        public Task<RaftReplicationResult> ReplicateLogs(int partitionId, string type, IEnumerable<byte[]> logs, bool autoCommit = true, long expectedGeneration = 0, long expectedTerm = 0, CancellationToken cancellationToken = default) => throw new NotImplementedException();
        public Task<RaftBatchReplicationResult> ReplicateEntries(int partitionId, IReadOnlyList<RaftProposalEntry> entries, CancellationToken cancellationToken = default) => throw new NotImplementedException();
        public Task<RaftReplicationResult> ReplicateCheckpoint(int partitionId, CancellationToken cancellationToken = default) => throw new NotImplementedException();
        public Task<(bool success, RaftOperationStatus status, long commitLogId)> CommitLogs(int partitionId, HLCTimestamp ticketId, CancellationToken cancellationToken = default) => throw new NotImplementedException();
        public Task<(bool success, RaftOperationStatus status, long commitLogId)> RollbackLogs(int partitionId, HLCTimestamp ticketId, CancellationToken cancellationToken = default) => throw new NotImplementedException();
        public Task<RaftOperationStatus> ForceLeaderForTestingAsync(int partitionId, CancellationToken cancellationToken = default) => throw new NotImplementedException();
        public Task<RaftOperationStatus> StepDownAsync(int partitionId, CancellationToken cancellationToken = default) => throw new NotImplementedException();
        public Task<RaftOperationStatus> TransferLeadershipAsync(int partitionId, string targetEndpoint, CancellationToken cancellationToken = default) => throw new NotImplementedException();

        public Task<RaftOperationStatus> RequestReseedAsync(int partitionId, CancellationToken cancellationToken = default) => throw new NotImplementedException();

        public RaftOperationStatus SetCandidacyWithheld(int partitionId, bool withheld) => throw new NotImplementedException();

        public bool IsCandidacyWithheld(int partitionId) => throw new NotImplementedException();
        public Task<RaftOperationStatus> SuspendHeartbeatsAsync(int partitionId, CancellationToken cancellationToken = default) => throw new NotImplementedException();
        public Task<RaftOperationStatus> ResumeHeartbeatsAsync(int partitionId, CancellationToken cancellationToken = default) => throw new NotImplementedException();
        public Task<RaftPartitionLifecycleResult> CreatePartitionAsync(int partitionId, RaftRoutingMode mode = RaftRoutingMode.Unrouted, (int start, int end)? hashRange = null, CancellationToken ct = default) => throw new NotImplementedException();
        public Task<RaftPartitionLifecycleResult> RemovePartitionAsync(int partitionId, CancellationToken ct = default) => throw new NotImplementedException();
        public Task<RaftPartitionLifecycleResult> SplitPartitionAsync(int sourcePartitionId, int targetPartitionId = 0, RaftSplitPlan? plan = null, CancellationToken ct = default) => throw new NotImplementedException();
        public Task<RaftPartitionLifecycleResult> MergePartitionsAsync(int survivorPartitionId, int sourcePartitionId, RaftMergePlan? plan = null, CancellationToken ct = default) => throw new NotImplementedException();
        public double GetPartitionLogOpsPerSecond(int partitionId) => 0;
        public int GetPartitionWalQueueDepth(int partitionId) => 0;
        public double GetPartitionCommitWaitMs(int partitionId) => 0;
        public long GetCommitIndex(int partitionId) => 0;
        public long GetStaleProposedSkippedCount(int partitionId) => 0;
        public IReadOnlyList<RaftSnapshotStatus> GetSnapshotStatuses(int partitionId) => Array.Empty<RaftSnapshotStatus>();

        public IReadOnlyList<RaftBackfillStatus> GetBackfillStatuses(int partitionId) => Array.Empty<RaftBackfillStatus>();

        public bool HostsPartition(int partitionId) => true;
        public string? GetPartitionLeaderHint(int partitionId) => null;
        public void RegisterPartitionStateTransfer(IRaftPartitionStateTransfer? transfer) { }

        public IDisposable HoldCommittedProposalRepliesForTesting(int partitionId, Action<HeldProposalReply> onHeld) => NoopDisposable.Instance;
        public IDisposable SetSnapshotInstallGateForTesting(int partitionId, SnapshotInstallPhase phase, Func<SnapshotInstallSignal, ValueTask> gate) => NoopDisposable.Instance;
        public Task<RaftOperationStatus> HoldConsumerAppliesForTesting(int partitionId, CancellationToken cancellationToken = default) => Task.FromResult(RaftOperationStatus.Errored);
        public Task<RaftOperationStatus> ResumeConsumerAppliesForTesting(int partitionId, CancellationToken cancellationToken = default) => Task.FromResult(RaftOperationStatus.Errored);
    }

    private sealed class CaptureLogger : ILogger<IRaft>
    {
        private int membershipLogCount;

        public int InfoCount => membershipLogCount;

        public IDisposable? BeginScope<TState>(TState state) where TState : notnull => null;
        public bool IsEnabled(LogLevel logLevel) => true;
        public void Log<TState>(LogLevel logLevel, EventId eventId, TState state, Exception? exception, Func<TState, Exception?, string> formatter)
        {
            if (logLevel == LogLevel.Information &&
                formatter(state, exception).StartsWith("Membership advanced", StringComparison.Ordinal))
                Interlocked.Increment(ref membershipLogCount);
        }
    }

    private sealed class FailingJoinStubRaft : IRaft
    {
        private readonly Exception throwOnJoin;
        public FailingJoinStubRaft(Exception throwOnJoin) { this.throwOnJoin = throwOnJoin; }

        public Task JoinCluster(IEnumerable<string> seeds, CancellationToken cancellationToken = default)
            => Task.FromException(throwOnJoin);
        public Task JoinCluster(CancellationToken cancellationToken = default) => Task.CompletedTask;

        public RaftConfiguration Configuration { get; } = new() { Host = "localhost", Port = 9999 };
        public string GetLocalEndpoint() => "localhost:9999";
        public ClusterMemberRole LocalRole => ClusterMemberRole.NotMember;
        public ClusterMembership GetMembership() => new();
        public Task LeaveCluster(bool dispose = false, CancellationToken cancellationToken = default) => Task.CompletedTask;
        public Task<LeaveClusterResult> RequestLeaveAsync(CancellationToken cancellationToken = default) => Task.FromResult(new LeaveClusterResult(LeaveClusterOutcome.NotInitialized, 0));

        public event Func<int, RaftLog, Task<bool>>? OnLogRestored { add { } remove { } }
        public event Func<int, RaftLog, Task<bool>>? OnReplicationReceived { add { } remove { } }
        public event Action<int, RaftLog>? OnReplicationError { add { } remove { } }
        public event Action<ClusterMembership>? OnMembershipChanged { add { } remove { } }
        public event Action<int>? OnRestoreStarted { add { } remove { } }
        public event Action<int>? OnRestoreFinished { add { } remove { } }
        public event Func<int, string, Task<bool>>? OnLeaderChanged { add { } remove { } }
        public event Func<int, long, Task>? OnLeadershipLost { add { } remove { } }
        public event Action<IReadOnlyList<RaftPartitionRange>>? OnPartitionMapChanged { add { } remove { } }

        public bool Joined => false;
        public bool IsInitialized => false;
        public IWAL WalAdapter => null!;
        public ICommunication Communication => null!;
        public IDiscovery Discovery => null!;
        public HybridLogicalClock HybridLogicalClock => null!;
        public IRaftReadScheduler ReadScheduler => null!;
        public IRaftWalScheduler WalScheduler => null!;

        public IReadOnlyList<RaftPartitionRange> GetPartitionMap() => Array.Empty<RaftPartitionRange>();
        public int GetPartitionKey(string partitionKey) => 0;
        public int GetPrefixPartitionKey(string prefixPartitionKey) => 0;
        public long GetPartitionGeneration(int partitionId) => 0;
        public long GetPartitionTerm(int partitionId) => -1;
        public ValueTask<long?> GetFollowerLagAsync(int partitionId, string followerEndpoint) => ValueTask.FromResult<long?>(null);
        public ValueTask<bool> AmILeaderQuick(int partitionId) => ValueTask.FromResult(false);
        public ValueTask<bool> AmILeader(int partitionId, CancellationToken cancellationToken) => ValueTask.FromResult(false);
        public ValueTask<bool> ConfirmLeadershipAsync(int partitionId, CancellationToken cancellationToken = default) => ValueTask.FromResult(false);
        public ValueTask<bool> ConfirmLocalApplicationAsync(int partitionId, CancellationToken cancellationToken = default) => throw new NotImplementedException();
        public IReadOnlyList<Kommander.System.RaftReplica> GetPartitionReplicas(int partitionId) => throw new NotImplementedException();
        public int GetEffectiveReplicationFactor(int partitionId) => throw new NotImplementedException();
        public Task<Kommander.Data.RaftPartitionLifecycleResult> SetReplicationFactorAsync(int partitionId, int replicationFactor, CancellationToken ct = default) => throw new NotImplementedException();
        public ValueTask<string> WaitForLeader(int partitionId, CancellationToken cancellationToken) => ValueTask.FromResult(string.Empty);
        public ValueTask<string> WaitForLeaderStableAsync(int partitionId, TimeSpan minStableFor, CancellationToken cancellationToken = default) => ValueTask.FromResult(string.Empty);
        public ValueTask<string> WaitForLeaderStableAsync(int partitionId, TimeSpan minStableFor, TimeSpan timeout, CancellationToken cancellationToken = default) => ValueTask.FromResult(string.Empty);
        public Task UpdateNodes() => Task.CompletedTask;
        public IList<RaftNode> GetNodes() => Array.Empty<RaftNode>();
        public HLCTimestamp GetLastNodeActivity(string endpoint) => HLCTimestamp.Zero;
        public IReadOnlyList<string> GetActiveNodes(TimeSpan within) => Array.Empty<string>();
        public Task Handshake(HandshakeRequest request) => Task.CompletedTask;
        public void RequestVote(RequestVotesRequest request) { }
        public void Vote(VoteRequest request) { }
        public void AppendLogs(AppendLogsRequest request) { }
        public void CompleteAppendLogs(CompleteAppendLogsRequest request) { }
        public void SetMinRetainIndex(int partitionId, long index) { }
        public IDisposable AcquireRetentionHold(int partitionId, long index) => NoopDisposable.Instance;
        public int GetLocalNodeId() => 99;
        public string GetLocalNodeName() => "stub";
        public void RegisterStateMachineTransfer(IRaftStateMachineTransfer? transfer) { }

        public void RegisterSystemStateTransfer(IRaftSystemStateTransfer? transfer) { }
        public Task<RaftReplicationResult> ReplicateLogs(int partitionId, string type, byte[] data, bool autoCommit = true, long expectedGeneration = 0, long expectedTerm = 0, CancellationToken cancellationToken = default) => throw new NotImplementedException();
        public Task<RaftReplicationResult> ReplicateLogs(int partitionId, string type, IEnumerable<byte[]> logs, bool autoCommit = true, long expectedGeneration = 0, long expectedTerm = 0, CancellationToken cancellationToken = default) => throw new NotImplementedException();
        public Task<RaftBatchReplicationResult> ReplicateEntries(int partitionId, IReadOnlyList<RaftProposalEntry> entries, CancellationToken cancellationToken = default) => throw new NotImplementedException();
        public Task<RaftReplicationResult> ReplicateCheckpoint(int partitionId, CancellationToken cancellationToken = default) => throw new NotImplementedException();
        public Task<(bool success, RaftOperationStatus status, long commitLogId)> CommitLogs(int partitionId, HLCTimestamp ticketId, CancellationToken cancellationToken = default) => throw new NotImplementedException();
        public Task<(bool success, RaftOperationStatus status, long commitLogId)> RollbackLogs(int partitionId, HLCTimestamp ticketId, CancellationToken cancellationToken = default) => throw new NotImplementedException();
        public Task<RaftOperationStatus> ForceLeaderForTestingAsync(int partitionId, CancellationToken cancellationToken = default) => throw new NotImplementedException();
        public Task<RaftOperationStatus> StepDownAsync(int partitionId, CancellationToken cancellationToken = default) => throw new NotImplementedException();
        public Task<RaftOperationStatus> TransferLeadershipAsync(int partitionId, string targetEndpoint, CancellationToken cancellationToken = default) => throw new NotImplementedException();

        public Task<RaftOperationStatus> RequestReseedAsync(int partitionId, CancellationToken cancellationToken = default) => throw new NotImplementedException();

        public RaftOperationStatus SetCandidacyWithheld(int partitionId, bool withheld) => throw new NotImplementedException();

        public bool IsCandidacyWithheld(int partitionId) => throw new NotImplementedException();
        public Task<RaftOperationStatus> SuspendHeartbeatsAsync(int partitionId, CancellationToken cancellationToken = default) => throw new NotImplementedException();
        public Task<RaftOperationStatus> ResumeHeartbeatsAsync(int partitionId, CancellationToken cancellationToken = default) => throw new NotImplementedException();
        public Task<RaftPartitionLifecycleResult> CreatePartitionAsync(int partitionId, RaftRoutingMode mode = RaftRoutingMode.Unrouted, (int start, int end)? hashRange = null, CancellationToken ct = default) => throw new NotImplementedException();
        public Task<RaftPartitionLifecycleResult> RemovePartitionAsync(int partitionId, CancellationToken ct = default) => throw new NotImplementedException();
        public Task<RaftPartitionLifecycleResult> SplitPartitionAsync(int sourcePartitionId, int targetPartitionId = 0, RaftSplitPlan? plan = null, CancellationToken ct = default) => throw new NotImplementedException();
        public Task<RaftPartitionLifecycleResult> MergePartitionsAsync(int survivorPartitionId, int sourcePartitionId, RaftMergePlan? plan = null, CancellationToken ct = default) => throw new NotImplementedException();
        public double GetPartitionLogOpsPerSecond(int partitionId) => 0;
        public int GetPartitionWalQueueDepth(int partitionId) => 0;
        public double GetPartitionCommitWaitMs(int partitionId) => 0;
        public long GetCommitIndex(int partitionId) => 0;
        public long GetStaleProposedSkippedCount(int partitionId) => 0;
        public IReadOnlyList<RaftSnapshotStatus> GetSnapshotStatuses(int partitionId) => Array.Empty<RaftSnapshotStatus>();

        public IReadOnlyList<RaftBackfillStatus> GetBackfillStatuses(int partitionId) => Array.Empty<RaftBackfillStatus>();

        public bool HostsPartition(int partitionId) => true;
        public string? GetPartitionLeaderHint(int partitionId) => null;
        public void RegisterPartitionStateTransfer(IRaftPartitionStateTransfer? transfer) { }

        public IDisposable HoldCommittedProposalRepliesForTesting(int partitionId, Action<HeldProposalReply> onHeld) => NoopDisposable.Instance;
        public IDisposable SetSnapshotInstallGateForTesting(int partitionId, SnapshotInstallPhase phase, Func<SnapshotInstallSignal, ValueTask> gate) => NoopDisposable.Instance;
        public Task<RaftOperationStatus> HoldConsumerAppliesForTesting(int partitionId, CancellationToken cancellationToken = default) => Task.FromResult(RaftOperationStatus.Errored);
        public Task<RaftOperationStatus> ResumeConsumerAppliesForTesting(int partitionId, CancellationToken cancellationToken = default) => Task.FromResult(RaftOperationStatus.Errored);
    }

    private sealed class NoopStubKahuna : IKahuna
    {
        public Task<bool> OnLogRestored(int partitionId, RaftLog log) => Task.FromResult(true);
        public Task<bool> OnReplicationReceived(int partitionId, RaftLog log) => Task.FromResult(true);
        public void OnReplicationError(int partitionId, RaftLog log) { }
        public Task<bool> OnLeaderChanged(int partitionId, string node) => Task.FromResult(true);
        public Task OnLeadershipLost(int partitionId, long term) => Task.CompletedTask;
        public Task FlushPersistenceAsync() => Task.CompletedTask;
        public Task BootstrapFromPitrBackupAsync(Guid leafBackupId, HLCTimestamp targetTime, Kommander.WAL.IWAL walAdapter, TimeSpan pitrWindow, TimeSpan baseSnapshotInterval) => throw new NotImplementedException();
        public Task StartBackupsAsync(CancellationToken ct = default) => Task.CompletedTask;
        public void RegisterKeyRange(string keySpace) { }
        public Task<bool> RegisterKeyRangeAsync(string keySpace, CancellationToken cancellationToken = default) => Task.FromResult(false);
        public Task<bool> RemoveKeyRangeAsync(string keySpace, CancellationToken cancellationToken = default) => Task.FromResult(false);
        public Task<KahunaRegisterKeyRangeResponse> RegisterKeyRangeWithOutcomeAsync(string keySpace, CancellationToken cancellationToken = default) => Task.FromResult(new KahunaRegisterKeyRangeResponse());
        public Task<KahunaRemoveKeyRangeResponse> RemoveKeyRangeWithOutcomeAsync(string keySpace, CancellationToken cancellationToken = default) => Task.FromResult(new KahunaRemoveKeyRangeResponse());
        public Task<KahunaSplitRangeResponse> SplitRangeAtKeyWithOutcomeAsync(string keySpace, string splitKey, CancellationToken cancellationToken = default) => Task.FromResult(new KahunaSplitRangeResponse());
        public Task<KahunaMergeRangesResponse> MergeRangesWithOutcomeAsync(CancellationToken cancellationToken = default) => Task.FromResult(new KahunaMergeRangesResponse());
        public KahunaRangeMapResponse GetRangeMap(string? keySpace = null) => new();

        public Task<KahunaRoutingMetadataResponse> GetRoutingMetadata(string? keySpace = null) => Task.FromResult(new KahunaRoutingMetadataResponse());
        public Task<int> TriggerAutoSplitAsync(CancellationToken ct = default) => Task.FromResult(0);
        public Task<int> TriggerAutoMergeAsync(CancellationToken ct = default) => Task.FromResult(0);

        public Task<(LockResponseType, long)> LocateAndTryLock(string resource, byte[] owner, int expiresMs, LockDurability durability, CancellationToken cancellationToken) => throw new NotImplementedException();
        public Task<(LockResponseType, long)> LocateAndTryExtendLock(string resource, byte[] owner, int expiresMs, LockDurability durability, CancellationToken cancellationToken) => throw new NotImplementedException();
        public Task<LockResponseType> LocateAndTryUnlock(string resource, byte[] owner, LockDurability durability, CancellationToken cancellationToken) => throw new NotImplementedException();
        public Task<(LockResponseType, ReadOnlyLockEntry?)> LocateAndGetLock(string resource, LockDurability durability, CancellationToken cancellationToken) => throw new NotImplementedException();
        public Task<(LockResponseType, long)> TryLock(string resource, byte[] owner, int expiresMs, LockDurability durability) => throw new NotImplementedException();
        public Task<(LockResponseType, long)> TryExtendLock(string resource, byte[] owner, int expiresMs, LockDurability durability) => throw new NotImplementedException();
        public Task<LockResponseType> TryUnlock(string resource, byte[] owner, LockDurability durability) => throw new NotImplementedException();
        public Task<(LockResponseType, ReadOnlyLockEntry?)> GetLock(string resource, LockDurability durability) => throw new NotImplementedException();
        public Task<KeyValueWriteAnswer> LocateAndTrySetKeyValue(HLCTimestamp transactionId, string key, byte[]? value, byte[]? compareValue, long compareRevision, KeyValueFlags flags, int expiresMs, KeyValueDurability durability, CancellationToken cancellationToken, long routedGeneration = 0, string coordinatorKey = "", TransactionOperationId operationId = default) => throw new NotImplementedException();
        public Task<List<KahunaSetKeyValueResponseItem>> LocateAndTrySetManyKeyValue(List<KahunaSetKeyValueRequestItem> setManyItems, CancellationToken cancellationToken, string coordinatorKey = "", TransactionOperationId operationId = default) => throw new NotImplementedException();
        public Task<List<KahunaDeleteKeyValueResponseItem>> LocateAndTryDeleteManyKeyValue(List<KahunaDeleteKeyValueRequestItem> deleteManyItems, CancellationToken cancellationToken, string coordinatorKey = "", TransactionOperationId operationId = default) => throw new NotImplementedException();
        public Task<(KeyValueResponseType, ReadOnlyKeyValueEntry?)> LocateAndTryExistsValue(HLCTimestamp transactionId, string key, long revision, HLCTimestamp readTimestamp, KeyValueDurability durability, CancellationToken cancellationToken, string coordinatorKey = "", TransactionOperationId operationId = default) => throw new NotImplementedException();
        public Task<KeyValueResponseType> LocateAndTryCheckWriteIntent(HLCTimestamp transactionId, string key, KeyValueDurability durability, CancellationToken cancellationToken) => throw new NotImplementedException();

        public Task<List<(KeyValueResponseType type, string key, KeyValueDurability durability)>> LocateAndTryCheckManyWriteIntents(HLCTimestamp transactionId, List<KeyValueConflictProbe> keys, CancellationToken cancellationToken) => throw new NotImplementedException();
        public ValueTask<(KeyValueResponseType, ReadOnlyKeyValueEntry?)> LocateAndTryGetValue(HLCTimestamp transactionId, string key, long revision, HLCTimestamp readTimestamp, KeyValueDurability durability, CancellationToken cancellationToken, string coordinatorKey = "", TransactionOperationId operationId = default, KeyValueReadMode readMode = KeyValueReadMode.Default, KeyValueIntentWait intentWait = default) => throw new NotImplementedException();
        public Task<KeyValueProbeResult[]> LocateAndTryProbeMany(HLCTimestamp transactionId, HLCTimestamp readTimestamp, IReadOnlyList<string> keys, KeyValueProbeLock lockMode, int expiresMs, KeyValueDurability durability, CancellationToken cancellationToken, string coordinatorKey = "", TransactionOperationId operationId = default, KeyValueReadMode readMode = KeyValueReadMode.Default, KeyValueIntentWait intentWait = default) => throw new NotImplementedException();

        public ValueTask<HLCTimestamp> GetNewestLocalReadTimestamp(IReadOnlyList<string> keySpaces) => throw new NotImplementedException();
        public Task<KeyValueProbeRangeResult[]> LocateAndTryProbeManyRanges(HLCTimestamp transactionId, HLCTimestamp readTimestamp, string prefix, IReadOnlyList<KeyValueProbeRange> seeks, KeyValueProbeLock lockMode, int expiresMs, KeyValueDurability durability, CancellationToken cancellationToken, string coordinatorKey = "", TransactionOperationId operationId = default, KeyValueReadMode readMode = KeyValueReadMode.Default) => throw new NotImplementedException();

        public Task<List<(KeyValueResponseType, string, KeyValueDurability, ReadOnlyKeyValueEntry?)>> LocateAndTryGetManyValues(HLCTimestamp transactionId, HLCTimestamp readTimestamp, List<(string key, long revision, KeyValueDurability durability)> keys, CancellationToken cancellationToken, string coordinatorKey = "", TransactionOperationId operationId = default) => throw new NotImplementedException();
        public Task<List<(KeyValueResponseType, string, KeyValueDurability, ReadOnlyKeyValueEntry?)>> LocateAndTryExistsManyValues(HLCTimestamp transactionId, HLCTimestamp readTimestamp, List<(string key, long revision, KeyValueDurability durability)> keys, CancellationToken cancellationToken, string coordinatorKey = "", TransactionOperationId operationId = default, HLCTimestamp lockOwnerId = default) => throw new NotImplementedException();
        public Task<KeyValueWriteAnswer> LocateAndTryDeleteKeyValue(HLCTimestamp transactionId, string key, KeyValueDurability durability, CancellationToken cancellationToken, string coordinatorKey = "", TransactionOperationId operationId = default) => throw new NotImplementedException();
        public Task<KeyValueWriteAnswer> LocateAndTryExtendKeyValue(HLCTimestamp transactionId, string key, int expiresMs, KeyValueDurability durability, CancellationToken cancellationToken, string coordinatorKey = "", TransactionOperationId operationId = default) => throw new NotImplementedException();
        public Task<KeyValueGetByBucketResult> LocateAndGetByBucket(HLCTimestamp transactionId, string prefixedKey, HLCTimestamp readTimestamp, KeyValueDurability durability, CancellationToken cancellationToken, string coordinatorKey = "", TransactionOperationId operationId = default) => throw new NotImplementedException();
        public Task<KeyValueGetByRangeResult> LocateAndGetByRange(HLCTimestamp transactionId, string prefix, string? startKey, bool startInclusive, string? endKey, bool endInclusive, int limit, HLCTimestamp readTimestamp, KeyValueDurability durability, CancellationToken cancellationToken, string coordinatorKey = "", TransactionOperationId operationId = default, bool snapshotAtLeader = false, KeyValueReadMode readMode = KeyValueReadMode.Default) => throw new NotImplementedException();
        public IAsyncEnumerable<(string Key, ReadOnlyKeyValueEntry Entry)> LocateAndScanRange(HLCTimestamp txId, string prefix, string? startKey, bool startInclusive, string? endKey, bool endInclusive, int pageSize, HLCTimestamp readTimestamp, KeyValueDurability durability, CancellationToken ct, string coordinatorKey = "", TransactionOperationId operationId = default, KeyValueScanObservationSink? observations = null, KeyValueReadMode readMode = KeyValueReadMode.Default) => throw new NotImplementedException();
        public Task<(KeyValueResponseType, long, HLCTimestamp)> TrySetKeyValue(HLCTimestamp transactionId, string key, byte[]? value, byte[]? compareValue, long compareRevision, KeyValueFlags flags, int expiresMs, KeyValueDurability durability, long routedGeneration = 0) => throw new NotImplementedException();
        public Task<(KeyValueResponseType, long, HLCTimestamp)> TryExtendKeyValue(HLCTimestamp transactionId, string key, int expiresMs, KeyValueDurability durability) => throw new NotImplementedException();
        public Task<(KeyValueResponseType, long, HLCTimestamp)> TryDeleteKeyValue(HLCTimestamp transactionId, string key, KeyValueDurability durability) => throw new NotImplementedException();
        public Task<List<KahunaDeleteKeyValueResponseItem>> DeleteManyNodeKeyValue(List<KahunaDeleteKeyValueRequestItem> items) => throw new NotImplementedException();
        public Task<(KeyValueResponseType, ReadOnlyKeyValueEntry?)> TryGetValue(HLCTimestamp transactionId, string key, long revision, HLCTimestamp readTimestamp, KeyValueDurability durability, KeyValueReadMode readMode = KeyValueReadMode.Default) => throw new NotImplementedException();
        public Task<List<(KeyValueResponseType, string, KeyValueDurability, ReadOnlyKeyValueEntry?)>> TryGetManyValues(HLCTimestamp transactionId, HLCTimestamp readTimestamp, List<(string key, long revision, KeyValueDurability durability)> keys) => throw new NotImplementedException();
        public Task<(KeyValueResponseType, ReadOnlyKeyValueEntry?)> TryExistsValue(HLCTimestamp transactionId, string key, long revision, HLCTimestamp readTimestamp, KeyValueDurability durability) => throw new NotImplementedException();
        public Task<List<(KeyValueResponseType, string, KeyValueDurability, ReadOnlyKeyValueEntry?)>> TryExistsManyValues(HLCTimestamp transactionId, HLCTimestamp readTimestamp, List<(string key, long revision, KeyValueDurability durability)> keys) => throw new NotImplementedException();
        public Task<bool> DurableOperationLocal(int partitionId, int kind, string logType, byte[] payload, CancellationToken cancellationToken) => throw new NotImplementedException();
        public Task<byte[]?> LookupTransactionRecordLocal(int partitionId, HLCTimestamp transactionId, long epoch, string anchorKey, CancellationToken cancellationToken) => throw new NotImplementedException();
        public Task<DurableBundleWireReply?> DurableBundleLocal(int partitionId, IReadOnlyList<(string LogType, byte[] Payload)> entries, bool terminal, int stage, IReadOnlyList<RangeFence> fences, CancellationToken cancellationToken) => throw new NotImplementedException();
        public Task<DurableDecisionWireReply?> DurableDecisionLocal(int partitionId, byte[] decisionDelta, HLCTimestamp transactionId, long epoch, IReadOnlyList<RangeFence> fences, CancellationToken cancellationToken) => throw new NotImplementedException();

        public Task<DurableOnePhaseWireReply?> DurableOnePhaseLocal(int partitionId, byte[] recordInitDelta, byte[] anchorPrepareDelta, byte[] decisionDelta, HLCTimestamp transactionId, long epoch, HLCTimestamp opId, IReadOnlyList<RangeFence> fences, long expectedTerm, CancellationToken cancellationToken) => throw new NotImplementedException();
        public Task<bool> ReplicateKeyValueRangePageLocal(int partitionId, byte[] page, CancellationToken cancellationToken) => throw new NotImplementedException();

        public Task<bool> ReplicateKeyValueRangePageOnLeader(int partitionId, byte[] page, CancellationToken cancellationToken) => throw new NotImplementedException();
        public Task<Kahuna.Server.KeyValues.Ranges.RangeHeldHistoryPage> GetRangeHeldHistoryPageLocal(int partitionId, string keySpace, string? startKey, string? endKey, IReadOnlyList<HLCTimestamp> pins, HLCTimestamp tombstonesSince, string? cursor, CancellationToken cancellationToken) => throw new NotSupportedException();

        public Task<(bool Ok, List<CompletionReceiptRecord> Receipts, byte[] TransactionRecords, byte[] PreparedIntents, byte[] CommittedHeads, bool HasMore, string? NextCursor)> GetRangeTransactionStateLocal(int partitionId, string? startKey, string? endKey, KeyValueRangeStateKinds kinds, string? cursor, int maxItems, CancellationToken cancellationToken) => throw new NotImplementedException();

        public Task<(bool Serviced, IReadOnlyList<KeyValueStagedBaseVerdictEntry> Verdicts)> GetStagedBaseVerdictsLocal(int partitionId, HLCTimestamp transactionId, long epoch, IReadOnlyList<string> keys, IReadOnlyList<KeyValueStagedBaseProbe>? probes, int waitMs, CancellationToken cancellationToken) => throw new NotImplementedException();
        public Task<KeyValueResponseType> TryCheckWriteIntentValue(HLCTimestamp transactionId, string key, KeyValueDurability durability, KeyValueConflictChecks checks = KeyValueConflictChecks.WriteIntent) => throw new NotImplementedException();

        public Task<List<(KeyValueResponseType type, string key, KeyValueDurability durability)>> TryCheckManyWriteIntentValues(HLCTimestamp transactionId, List<KeyValueConflictProbe> keys) => throw new NotImplementedException();
        public Task<List<(KeyValueResponseType type, string key, KeyValueDurability durability)>> TryCheckManyWriteIntentValuesConfirmed(HLCTimestamp transactionId, List<KeyValueConflictProbe> keys, CancellationToken cancellationToken) => throw new NotImplementedException();
        public Task<(KeyValueResponseType, string, KeyValueDurability, HLCTimestamp HolderTransactionId)> LocateAndTryAcquireExclusiveLock(HLCTimestamp transactionId, string key, int expiresMs, KeyValueDurability durability, CancellationToken cancellationToken, string coordinatorKey = "", TransactionOperationId operationId = default) => throw new NotImplementedException();
        public Task<KeyValueResponseType> LocateAndTryAcquireExclusivePrefixLock(HLCTimestamp transactionId, string prefixKey, int expiresMs, KeyValueDurability durability, CancellationToken cancellationToken, string coordinatorKey = "", TransactionOperationId operationId = default) => throw new NotImplementedException();
        public Task<(KeyValueResponseType, HLCTimestamp HolderTransactionId)> LocateAndTryAcquireRangeLock(HLCTimestamp transactionId, string prefix, string? startKey, bool startInclusive, string? endKey, bool endInclusive, int expiresMs, KeyValueDurability durability, RangeLockMode mode, CancellationToken cancellationToken, string coordinatorKey = "", TransactionOperationId operationId = default, KeyValueIntentWait intentWait = default) => throw new NotImplementedException();
        public Task<(KeyValueResponseType, HLCTimestamp HolderTransactionId)> LocateAndTryAcquireExclusiveRangeLock(HLCTimestamp transactionId, string prefix, string? startKey, bool startInclusive, string? endKey, bool endInclusive, int expiresMs, KeyValueDurability durability, CancellationToken cancellationToken) => throw new NotImplementedException();
        public Task<List<(KeyValueResponseType, string, KeyValueDurability, HLCTimestamp HolderTransactionId)>> LocateAndTryAcquireManyExclusiveLocks(HLCTimestamp transactionId, List<(string key, int expiresMs, KeyValueDurability durability)> keys, CancellationToken cancellationToken, string coordinatorKey = "", TransactionOperationId operationId = default) => throw new NotImplementedException();
        public Task<(KeyValueResponseType, string)> LocateAndTryReleaseExclusiveLock(HLCTimestamp transactionId, string key, KeyValueDurability durability, CancellationToken cancellationToken, string coordinatorKey = "", TransactionOperationId operationId = default) => throw new NotImplementedException();
        public Task<KeyValueResponseType> LocateAndTryReleaseExclusivePrefixLock(HLCTimestamp transactionId, string prefixKey, KeyValueDurability durability, CancellationToken cancellationToken, string coordinatorKey = "", TransactionOperationId operationId = default) => throw new NotImplementedException();
        public Task<KeyValueResponseType> LocateAndTryReleaseExclusiveRangeLock(HLCTimestamp transactionId, string prefix, string? startKey, bool startInclusive, string? endKey, bool endInclusive, KeyValueDurability durability, CancellationToken cancellationToken, string coordinatorKey = "", TransactionOperationId operationId = default) => throw new NotImplementedException();
        public Task<List<(KeyValueResponseType, string, KeyValueDurability)>> LocateAndTryReleaseManyExclusiveLocks(HLCTimestamp transactionId, List<(string key, KeyValueDurability durability)> keys, CancellationToken cancellationToken) => throw new NotImplementedException();
        public Task<(KeyValueResponseType, HLCTimestamp, string, KeyValueDurability)> LocateAndTryPrepareMutations(HLCTimestamp transactionId, HLCTimestamp commitId, string key, KeyValueDurability durability, CancellationToken cancellationToken, long routedGeneration = 0, string? recordAnchorKey = null) => throw new NotImplementedException();
        public Task<List<(KeyValueResponseType, HLCTimestamp, string, KeyValueDurability)>> LocateAndTryPrepareManyMutations(HLCTimestamp transactionId, HLCTimestamp commitId, List<(string key, KeyValueDurability durability)> keys, CancellationToken cancellationToken, string? recordAnchorKey = null) => throw new NotImplementedException();
        public Task<(KeyValueResponseType, long)> LocateAndTryCommitMutations(HLCTimestamp transactionId, string key, HLCTimestamp ticketId, KeyValueDurability durability, CancellationToken cancellationToken) => throw new NotImplementedException();
        public Task<List<(KeyValueResponseType, string, long, KeyValueDurability)>> LocateAndTryCommitManyMutations(HLCTimestamp transactionId, List<(string key, HLCTimestamp ticketId, KeyValueDurability durability)> keys, CancellationToken cancellationToken) => throw new NotImplementedException();
        public Task<(KeyValueResponseType, long)> LocateAndTryRollbackMutations(HLCTimestamp transactionId, string key, HLCTimestamp ticketId, KeyValueDurability durability, CancellationToken cancellationToken) => throw new NotImplementedException();
        public Task<List<(KeyValueResponseType, string, long, KeyValueDurability)>> LocateAndTryRollbackManyMutations(HLCTimestamp transactionId, List<(string key, HLCTimestamp ticketId, KeyValueDurability durability)> keys, CancellationToken cancellationToken) => throw new NotImplementedException();
        public Task<(KeyValueResponseType, TransactionHandle)> LocateAndStartTransaction(KeyValueTransactionOptions options, CancellationToken cancellationToken) => throw new NotImplementedException();
        public Task<TransactionCommitAnswer> LocateAndCommitTransaction(TransactionHandle handle, CancellationToken cancellationToken) => throw new NotImplementedException();
        public Task<KeyValueResponseType> LocateAndRollbackTransaction(TransactionHandle handle, CancellationToken cancellationToken) => throw new NotImplementedException();
        public Task<IReadOnlyList<KeyValueResponseType>> LocateAndRenewTransactionLeases(IReadOnlyList<TransactionHandle> handles, CancellationToken cancellationToken) => throw new NotImplementedException();
        public IReadOnlyList<TransactionSessionInfo> GetLocalTransactionSessions() => throw new NotImplementedException();
        public Task<(OperationRegistrationOutcome outcome, KeyValueResponseType cachedType, long cachedRevision, HLCTimestamp cachedTimestamp, string? recordAnchorKey, TransactionConflictPolicy conflictPolicy)> LocateAndBeginOperation(string coordinatorKey, HLCTimestamp transactionId, TransactionOperationId operationId, OperationKind kind, byte[]? payloadDigest, CancellationToken cancellationToken) => throw new NotImplementedException();
        public Task<(KeyValueResponseType outcome, string? anchor)> LocateAndCompleteOperation(string coordinatorKey, HLCTimestamp transactionId, TransactionOperationId operationId, OperationCompletionPayload payload, CancellationToken cancellationToken) => throw new NotImplementedException();
        public Task<(KeyValueResponseType outcome, string? anchor)> CompleteOperationInbound(string coordinatorKey, HLCTimestamp transactionId, TransactionOperationId operationId, OperationCompletionPayload payload) => throw new NotImplementedException();
        public (OperationRegistrationOutcome outcome, KeyValueResponseType cachedType, long cachedRevision, HLCTimestamp cachedTimestamp, string? recordAnchorKey, TransactionConflictPolicy conflictPolicy) BeginOperation(HLCTimestamp transactionId, TransactionOperationId operationId, OperationKind kind, byte[]? payloadDigest) => throw new NotImplementedException();
        public string? CompleteOperation(HLCTimestamp transactionId, TransactionOperationId operationId, OperationCompletionPayload payload) => throw new NotImplementedException();
        public Task<TransactionWorkingSet?> LocateAndGetTransactionWorkingSet(string coordinatorKey, HLCTimestamp transactionId, CancellationToken cancellationToken) => throw new NotImplementedException();
        public Task<(KeyValueResponseType, TransactionWorkingSet?)> LocateAndCloseTransaction(string coordinatorKey, HLCTimestamp transactionId, CancellationToken cancellationToken) => throw new NotImplementedException();
        public TransactionWorkingSet? GetTransactionWorkingSet(HLCTimestamp transactionId) => throw new NotImplementedException();
        public Task<(KeyValueResponseType, TransactionWorkingSet?)> CloseTransaction(HLCTimestamp transactionId, CancellationToken cancellationToken) => throw new NotImplementedException();
        public Task<(KeyValueResponseType, string, KeyValueDurability, HLCTimestamp HolderTransactionId)> TryAcquireExclusiveLock(HLCTimestamp transactionId, string key, int expiresMs, KeyValueDurability durability) => throw new NotImplementedException();
        public Task<KeyValueResponseType> TryAcquireExclusivePrefixLock(HLCTimestamp transactionId, string prefixKey, int expiresMs, KeyValueDurability durability) => throw new NotImplementedException();
        public Task<(KeyValueResponseType, HLCTimestamp HolderTransactionId)> TryAcquireRangeLock(HLCTimestamp transactionId, string prefix, string? startKey, bool startInclusive, string? endKey, bool endInclusive, int expiresMs, KeyValueDurability durability, RangeLockMode mode) => throw new NotImplementedException();
        public Task<(KeyValueResponseType, HLCTimestamp HolderTransactionId)> TryAcquireExclusiveRangeLock(HLCTimestamp transactionId, string prefix, string? startKey, bool startInclusive, string? endKey, bool endInclusive, int expiresMs, KeyValueDurability durability) => throw new NotImplementedException();
        public Task<List<KeyValueRangeLock>> GetRangeLocks(string keySpace) => throw new NotImplementedException();
        public Task ImportRangeLocks(string keySpace, List<KeyValueRangeLock> locks) => throw new NotImplementedException();
        public Task ImportCompletionReceipts(IReadOnlyCollection<CompletionReceiptRecord> receipts) => throw new NotImplementedException();
        public Task<bool> ImportCompletionReceiptsReplicated(int partitionId, IReadOnlyCollection<CompletionReceiptRecord> receipts) => throw new NotImplementedException();
        public Task<bool> ForgetCompletionReceiptsReplicated(int partitionId, IReadOnlyCollection<CompletionReceiptRecord> receipts) => throw new NotImplementedException();
        public Task<(KeyValueResponseType, string)> TryReleaseExclusiveLock(HLCTimestamp transactionId, string key, KeyValueDurability durability) => throw new NotImplementedException();
        public Task<KeyValueResponseType> TryReleaseExclusivePrefixLock(HLCTimestamp transactionId, string prefixKey, KeyValueDurability durability) => throw new NotImplementedException();
        public Task<KeyValueResponseType> TryReleaseExclusiveRangeLock(HLCTimestamp transactionId, string prefix, string? startKey, bool startInclusive, string? endKey, bool endInclusive, KeyValueDurability durability) => throw new NotImplementedException();
        public Task<(KeyValueResponseType, HLCTimestamp, string, KeyValueDurability)> TryPrepareMutations(HLCTimestamp transactionId, HLCTimestamp commitId, string key, KeyValueDurability durability, long routedGeneration = 0, string? recordAnchorKey = null) => throw new NotImplementedException();
        public Task<(KeyValueResponseType, long)> TryCommitMutations(HLCTimestamp transactionId, string key, HLCTimestamp proposalTicketId, KeyValueDurability durability) => throw new NotImplementedException();
        public Task<(KeyValueResponseType, long)> TryRollbackMutations(HLCTimestamp transactionId, string key, HLCTimestamp proposalTicketId, KeyValueDurability durability) => throw new NotImplementedException();
        public Task<KeyValueTransactionResult> TryExecuteTransactionScript(ReadOnlyMemory<byte> script, string? hash, List<KeyValueParameter>? parameters, TransactionPriority priority = TransactionPriority.Normal) => throw new NotImplementedException();
        public Task<KeyValueGetByBucketResult> GetByBucket(HLCTimestamp transactionId, string prefixKeyName, HLCTimestamp readTimestamp, KeyValueDurability durability) => throw new NotImplementedException();
        public Task<KeyValueGetByBucketResult> ScanByPrefix(string prefixKeyName, HLCTimestamp readTimestamp, KeyValueDurability durability, bool includeTombstones = false) => throw new NotImplementedException();
        public Task<KeyValueGetByBucketResult> ScanAllByPrefix(string prefixKeyName, HLCTimestamp readTimestamp, KeyValueDurability durability, CancellationToken cancellationToken) => throw new NotImplementedException();
        public Task<(KeyValueResponseType, TransactionHandle)> StartTransaction(KeyValueTransactionOptions options) => throw new NotImplementedException();
        public Task<TransactionCommitAnswer> CommitTransaction(TransactionHandle handle) => throw new NotImplementedException();
        public Task<KeyValueResponseType> RollbackTransaction(TransactionHandle handle) => throw new NotImplementedException();
        public Task<(SequenceResponseType, ReadOnlySequenceEntry?)> LocateAndGetSequence(string name, SequenceDurability durability, CancellationToken cancellationToken) => throw new NotImplementedException();
        public Task<(SequenceResponseType, long)> LocateAndCreateSequence(string name, long initialValue, long increment, long? maxValue, int? blockSize, SequenceDurability durability, CancellationToken cancellationToken) => throw new NotImplementedException();

        public Task<(SequenceResponseType, long)> LocateAndUpdateSequence(string name, SequenceUpdate update, SequenceDurability durability, CancellationToken cancellationToken) => throw new NotImplementedException();
        public Task<(SequenceResponseType, SequenceAllocation)> LocateAndNextSequenceValue(string name, string? idempotencyKey, SequenceDurability durability, CancellationToken cancellationToken) => throw new NotImplementedException();
        public Task<(SequenceResponseType, SequenceAllocation)> LocateAndReserveSequenceRange(string name, int count, string? idempotencyKey, SequenceDurability durability, CancellationToken cancellationToken) => throw new NotImplementedException();
        public Task<SequenceResponseType> LocateAndDeleteSequence(string name, SequenceDurability durability, CancellationToken cancellationToken) => throw new NotImplementedException();

        public bool IsBackupConfigured => false;
        public bool IsRemoteRestoreAllowed => false;
        public Task<KahunaBackupInfo> TakeFullBackupAsync(CancellationToken ct = default) => throw new NotImplementedException();
        public Task<KahunaBackupInfo> TakeIncrementalBackupAsync(Guid parentBackupId, CancellationToken ct = default) => throw new NotImplementedException();
        public Task<KahunaBackupInfo> TakeCoordinatedBackupAsync(CancellationToken ct = default) => throw new NotImplementedException();
        public Task<Kahuna.Server.Persistence.Pitr.BackupPartResult> CaptureBackupPartAsync(Kahuna.Server.Persistence.Pitr.BackupPartRequest request, Kahuna.Server.Persistence.Pitr.IBackupPartSink sink, CancellationToken ct = default) => throw new NotImplementedException();
        public Task<IReadOnlyList<KahunaBackupInfo>> ListBackupsAsync(CancellationToken ct = default) => throw new NotImplementedException();
        public Task<IReadOnlyList<KahunaBackupInfo>> GetBackupChainAsync(Guid leafBackupId, CancellationToken ct = default) => throw new NotImplementedException();
        public Task<KahunaRestoreResponse> RestoreToAsync(Guid leafBackupId, string targetDir, long targetTimeMs, CancellationToken ct = default) => throw new NotImplementedException();
        public Task<KahunaBackupGcResult> RunBackupGarbageCollectionAsync(bool dryRun, CancellationToken ct = default) => throw new NotImplementedException();
        public Task<(KeyValueResponseType Type, string HoldId, HLCTimestamp LeaseExpiry)> LocateAndAcquireSnapshotHold(string holderId, HLCTimestamp timestamp, int leaseMs, CancellationToken ct) => throw new NotImplementedException();
        public Task<(KeyValueResponseType Type, HLCTimestamp LeaseExpiry)> LocateAndRenewSnapshotHold(string holdId, int leaseMs, CancellationToken ct) => throw new NotImplementedException();
        public Task<KeyValueResponseType> LocateAndReleaseSnapshotHold(string holdId, CancellationToken ct) => throw new NotImplementedException();
        public Task<(KeyValueResponseType Type, HLCTimestamp EffectiveFloor, int LiveHolds)> GetSnapshotFloor(CancellationToken ct) => throw new NotImplementedException();

        public Task<(KeyValueResponseType Type, KeyValueApplyFingerprint Fingerprint)> GetPartitionApplyFingerprint(int partitionId, CancellationToken ct) => throw new NotImplementedException();
        public Task<(KeyValueResponseType Type, bool Held, long AppliedLogId)> GetPreparedIntentPresence(int partitionId, HLCTimestamp transactionId, long epoch, string key, CancellationToken ct) => throw new NotImplementedException();
        public Task<(KeyValueResponseType Type, int Settled, int Decided, int Undecided)> SettleDecidedBlockers(int partitionId, IReadOnlyList<string> keys, HLCTimestamp transactionId, long epoch, CancellationToken ct) => throw new NotImplementedException();
        public Task<Kahuna.Server.KeyValues.Ranges.RangeQuiesceAnswer> ConfirmRangeQuiesce(int partitionId, string keySpace, string? startKey, string? endKey, HLCTimestamp owner, CancellationToken ct, long sealGeneration = 0, long expectedTerm = 0) => throw new NotImplementedException();
        public Task<(KeyValueResponseType Type, HLCTimestamp Timestamp)> GetScanSnapshot(IReadOnlyList<int> partitionIds, CancellationToken ct) => throw new NotImplementedException();
        public Task<Kahuna.Server.KeyValues.Watch.KeyValueWatchOpening> WatchKeyValues(KeyValueWatchRequest request, CancellationToken ct) => throw new NotImplementedException();

        public Task<HistoryHoldAnswer> HistoryHold(HistoryHoldRequest request, CancellationToken ct) => throw new NotImplementedException();
    }
}
