
using System.Net;
using System.Text;
using System.Text.Json;
using Grpc.Net.Client;
using Kahuna.Shared.Communication.Grpc;
using Kahuna.Communication.External;
using Kahuna.Server.KeyValues;
using Kahuna.Shared.Communication.Rest;
using Kahuna.Shared.KeyValue;

using Kommander;
using Kommander.Communication;
using Kommander.Data;
using Kommander.Diagnostics;
using Kommander.Discovery;
using Kommander.Scheduling;
using Kommander.System;
using Kommander.Time;
using Kommander.WAL;
using Kommander.WAL.IO;

using Microsoft.AspNetCore.Http;
using Microsoft.Extensions.Logging;

namespace Kahuna.Server.Tests;

/// <summary>
/// Coverage for decommissioning a running node over the API. Removing a node by stopping it and
/// waiting for failure detection costs the suspicion timeout plus the eviction grace per node and
/// logs a planned removal as a failure; committing the removal while the node is still up replaces
/// that with one consensus round trip and a verdict the caller can act on. The verdict is what
/// these tests pin down: the removal must be reported as committed only when it committed, the
/// last-voter refusal must be permanent and must leave the node serving, and a node that left must
/// not quietly re-admit itself while it keeps running.
/// </summary>
public sealed class TestClusterLeave : BaseCluster
{
    private readonly ILoggerFactory loggerFactory;
    private readonly ILogger<IRaft> raftLogger;
    private readonly ILogger<IKahuna> kahunaLogger;

    public TestClusterLeave(ITestOutputHelper outputHelper)
    {
        loggerFactory = TestLogFactory.Create(outputHelper);
        raftLogger = loggerFactory.CreateLogger<IRaft>();
        kahunaLogger = loggerFactory.CreateLogger<IKahuna>();
    }

    [Theory, CombinatorialData]
    public async Task Leave_ThreeNodeCluster_CommitsAndSurvivorsKeepServing(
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

            LeaveClusterResult result = await ClusterLeave.ExecuteAsync(
                raft3, TestContext.Current.CancellationToken);

            Assert.Equal(LeaveClusterOutcome.Committed, result.Outcome);
            Assert.True(result.MembershipVersion > versionBefore,
                $"Expected a roster version above {versionBefore}, got {result.MembershipVersion}.");
            Assert.Equal(StatusCodes.Status200OK, ClusterLeave.ToStatusCode(result.Outcome));

            KahunaClusterLeaveResponse response = ClusterLeave.ToResponse(result);
            Assert.True(response.Left);
            Assert.False(response.Retryable);

            // The survivors drop the leaver from their committed roster.
            await WaitUntilAsync(() =>
            {
                ClusterMembership m = raft1.GetMembership();
                return m.MembershipVersion > versionBefore
                    && m.Members.Count(x =>
                        x.Role != ClusterMemberRole.Leaving &&
                        x.Role != ClusterMemberRole.NotMember) == 2;
            }, timeoutMs: 30_000);

            Assert.DoesNotContain(raft1.GetMembership().Members, m =>
                m.Endpoint == "localhost:8003" && m.Role == ClusterMemberRole.Voter);

            // …and keep serving reads and writes throughout.
            string key = $"leave-{Guid.NewGuid():N}";
            (KeyValueResponseType setType, _, _) = await kahuna1.LocateAndTrySetKeyValue(
                HLCTimestamp.Zero, key, Encoding.UTF8.GetBytes("after-leave"), null, -1,
                KeyValueFlags.Set, 0, KeyValueDurability.Ephemeral,
                TestContext.Current.CancellationToken);
            Assert.Equal(KeyValueResponseType.Set, setType);

            (KeyValueResponseType getType, ReadOnlyKeyValueEntry? entry) = await kahuna2.LocateAndTryGetValue(
                HLCTimestamp.Zero, key, -1, HLCTimestamp.Zero,
                KeyValueDurability.Ephemeral, TestContext.Current.CancellationToken);
            Assert.Equal(KeyValueResponseType.Get, getType);
            Assert.NotNull(entry);

            // The departed node is still up — that is the whole point of separating leaving from
            // stopping — so a repeat request is answered, and answered idempotently.
            LeaveClusterResult again = await ClusterLeave.ExecuteAsync(
                raft3, TestContext.Current.CancellationToken);

            Assert.Equal(LeaveClusterOutcome.NotAMember, again.Outcome);
            Assert.True(again.Left);
            Assert.Equal(StatusCodes.Status200OK, ClusterLeave.ToStatusCode(again.Outcome));

            // Auto-rejoin exists to rescue a node evicted while it was down; it must not undo a
            // decommission the operator asked for.
            await Task.Delay(3_000, TestContext.Current.CancellationToken);
            Assert.DoesNotContain(raft1.GetMembership().Members, m => m.Endpoint == "localhost:8003");
        }
        finally
        {
            await LeaveClusterSingle(raft1);
            await LeaveClusterSingle(raft2);
            try { await LeaveClusterSingle(raft3); } catch { }
        }
    }

    /// <summary>
    /// The last voter cannot be removed — the cluster would be left unable to commit anything. The
    /// refusal must be permanent (409, not retryable) and must cost the node nothing: it stays a
    /// Voter and goes on serving, rather than parking in Leaving with elections suppressed.
    /// </summary>
    [Theory, CombinatorialData]
    public async Task Leave_LastVoter_IsRefusedAndNodeKeepsServing(
        [CombinatorialValues("memory")] string walStorage,
        [CombinatorialValues(3)] int partitions)
    {
        (IRaft raft1, IRaft raft2, IRaft raft3,
         IKahuna kahuna1, IKahuna _, IKahuna _) =
            await AssembleThreNodeCluster(walStorage, partitions, raftLogger, kahunaLogger);

        try
        {
            await WaitForSeededRosterAsync(raft1, raft2, raft3);

            // Shrink to a single voter first — the refusal only exists at that boundary.
            await raft3.LeaveCluster(dispose: false, TestContext.Current.CancellationToken);
            await raft2.LeaveCluster(dispose: false, TestContext.Current.CancellationToken);

            await WaitUntilAsync(() =>
                raft1.GetMembership().Members.Count(x => x.Role == ClusterMemberRole.Voter) == 1,
                timeoutMs: 30_000);

            // The refusal is the leader's verdict, so the sole survivor has to have taken over the
            // system partition after the other two left before its own request can be answered.
            await WaitUntilAsync(async () => await raft1.AmILeaderQuick(0).AsTask(), timeoutMs: 30_000);

            long versionBefore = raft1.GetMembership().MembershipVersion;

            LeaveClusterResult result = await ClusterLeave.ExecuteAsync(
                raft1, TestContext.Current.CancellationToken);

            Assert.Equal(LeaveClusterOutcome.RefusedInsufficientVoters, result.Outcome);
            Assert.False(result.Left);
            Assert.True(result.Terminal);

            KahunaClusterLeaveResponse response = ClusterLeave.ToResponse(result);
            Assert.Equal(StatusCodes.Status409Conflict, ClusterLeave.ToStatusCode(result.Outcome));
            Assert.False(response.Retryable);
            Assert.False(response.Left);

            // Nothing was committed and the node did not give up its role: a refused leave must
            // leave the node campaigning and serving, not parked in Leaving.
            Assert.Equal(versionBefore, raft1.GetMembership().MembershipVersion);
            Assert.Equal(ClusterMemberRole.Voter, raft1.LocalRole);
            Assert.Contains(raft1.GetMembership().Members, m =>
                m.Endpoint == "localhost:8001" && m.Role == ClusterMemberRole.Voter);

            string key = $"refused-{Guid.NewGuid():N}";

            // The departed voters are still up, and until the survivor wins the key's partition
            // election its cached leader still points at one of them — a set in that window is
            // answered MustRetry (the retryable leader-change contract), not served. "Keeps
            // serving" means serving once its elections settle, so wait for the key partition's
            // leadership the same way the refusal above waited for the system partition's —
            // resolved with the same routing the locator applies.
            int keyPartition = new Kahuna.Server.KeyValues.Ranges.DataPartitionRouter(raft1).Locate(key);
            await WaitUntilAsync(async () => await raft1.AmILeaderQuick(keyPartition).AsTask(), timeoutMs: 30_000);

            (KeyValueResponseType setType, _, _) = await kahuna1.LocateAndTrySetKeyValue(
                HLCTimestamp.Zero, key, Encoding.UTF8.GetBytes("still-serving"), null, -1,
                KeyValueFlags.Set, 0, KeyValueDurability.Ephemeral,
                TestContext.Current.CancellationToken);
            Assert.Equal(KeyValueResponseType.Set, setType);
        }
        finally
        {
            try { await LeaveClusterSingle(raft1); } catch { }
            try { await LeaveClusterSingle(raft2); } catch { }
            try { await LeaveClusterSingle(raft3); } catch { }
        }
    }

    /// <summary>
    /// Bound on a write that follows a refused leave. A node whose removal committed accepts the
    /// write and never commits it, so the bound turns that state into a failure.
    /// </summary>
    private static readonly TimeSpan WriteBound = TimeSpan.FromSeconds(20);

    /// <summary>
    /// A standalone node forms its quorum from two phantom witnesses, and the roster holds them as
    /// voters. The node is the only one that holds data, so a leave must be refused. Two checks
    /// refuse it: the leave entry point of the REST and gRPC routes, and consensus itself, to
    /// which the node declares its witnesses. The second check covers a host that sends the leave
    /// request to consensus directly.
    /// </summary>
    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task Leave_StandaloneNode_IsRefusedAndNodeKeepsServing(bool directToConsensus)
    {
        CancellationToken ct = TestContext.Current.CancellationToken;

        await using EmbeddedKahunaNode node = new(new()
        {
            Storage = "memory",
            WalStorage = "memory",
            InitialPartitions = 1
        }, loggerFactory);

        await node.StartAsync(ct);

        string key = $"standalone-leave-{Guid.NewGuid():N}";
        await node.WaitForLeaderForKeyAsync(key, ct);

        string local = node.Raft.GetLocalEndpoint();
        ClusterMembership before = node.Raft.GetMembership();

        // The premise: the roster is committed, and its other voters are the two witnesses.
        Assert.True(before.MembershipVersion > 0);
        Assert.Equal(3, before.Members.Count(m => m.Role == ClusterMemberRole.Voter));
        Assert.Equal(2, before.Members.Count(m => EmbeddedRaftCommunication.IsWitness(m.Endpoint)));
        Assert.Equal(ClusterMemberRole.Voter, node.Raft.LocalRole);

        for (int attempt = 0; attempt < 2; attempt++)
        {
            LeaveClusterResult result = directToConsensus
                ? await node.Raft.RequestLeaveAsync(ct).WaitAsync(WriteBound, ct)
                : await ClusterLeave.ExecuteAsync(node.Raft, ct);

            Assert.Equal(LeaveClusterOutcome.RefusedInsufficientVoters, result.Outcome);
            Assert.False(result.Left);
            Assert.Equal(before.MembershipVersion, result.MembershipVersion);
            Assert.Equal(StatusCodes.Status409Conflict, ClusterLeave.ToStatusCode(result.Outcome));
            Assert.False(ClusterLeave.ToResponse(result).Retryable);

            ClusterMembership after = node.Raft.GetMembership();
            Assert.Equal(before.MembershipVersion, after.MembershipVersion);
            Assert.Equal(ClusterMemberRole.Voter, node.Raft.LocalRole);
            Assert.Contains(after.Members, m => m.Endpoint == local && m.Role == ClusterMemberRole.Voter);
        }

        // A persistent write goes through the log, so it completes only if the node still commits.
        (KeyValueResponseType setType, _, _) = await node.Kahuna.LocateAndTrySetKeyValue(
            HLCTimestamp.Zero, key, Encoding.UTF8.GetBytes("still-serving"), null, -1,
            KeyValueFlags.Set, 0, KeyValueDurability.Persistent, ct).WaitAsync(WriteBound, ct);
        Assert.Equal(KeyValueResponseType.Set, setType);

        (KeyValueResponseType getType, ReadOnlyKeyValueEntry? entry) = await node.Kahuna.LocateAndTryGetValue(
            HLCTimestamp.Zero, key, -1, HLCTimestamp.Zero, KeyValueDurability.Persistent, ct).AsTask().WaitAsync(WriteBound, ct);
        Assert.Equal(KeyValueResponseType.Get, getType);
        Assert.NotNull(entry);
    }

    /// <summary>
    /// The same refusal through the two routes of a single-node server: REST answers 409 with the
    /// outcome in the body, and gRPC answers the same outcome. The node stays a voter, stays ready
    /// and commits a write afterwards.
    /// </summary>
    [Fact]
    public async Task Leave_StandaloneServer_IsRefusedOnRestAndGrpc()
    {
        CancellationToken ct = TestContext.Current.CancellationToken;

        await using KahunaTestHost host = await KahunaTestHost.StartAsync(loggerFactory, ct);
        using HttpClient http = new() { Timeout = WriteBound };
        using GrpcChannel channel = GrpcChannel.ForAddress(host.GrpcUrl);
        Cluster.ClusterClient cluster = new(channel);

        KahunaClusterMembershipResponse before = await ReadMembership(http, host, ct);
        Assert.True(before.MembershipVersion > 0);
        Assert.Equal(nameof(ClusterMemberRole.Voter), before.LocalRole);

        using HttpResponseMessage rest = await http.PostAsync(
            host.RestUrl + "/v1/cluster/leave", new StringContent("{}", Encoding.UTF8, "application/json"), ct);

        Assert.Equal(HttpStatusCode.Conflict, rest.StatusCode);

        KahunaClusterLeaveResponse? body = JsonSerializer.Deserialize(
            await rest.Content.ReadAsStringAsync(ct), KahunaJsonContext.Default.KahunaClusterLeaveResponse);

        Assert.NotNull(body);
        Assert.Equal(nameof(LeaveClusterOutcome.RefusedInsufficientVoters), body.Outcome);
        Assert.False(body.Left);
        Assert.False(body.Retryable);
        Assert.Equal(before.MembershipVersion, body.MembershipVersion);

        GrpcClusterLeaveResponse grpc = await cluster.LeaveAsync(
            new GrpcClusterLeaveRequest(), deadline: DateTime.UtcNow.Add(WriteBound), cancellationToken: ct);

        Assert.Equal(GrpcLeaveClusterOutcome.LeaveClusterOutcomeRefusedInsufficientVoters, grpc.Outcome);
        Assert.False(grpc.Left);
        Assert.False(grpc.Retryable);
        Assert.Equal(before.MembershipVersion, grpc.MembershipVersion);

        KahunaClusterMembershipResponse after = await ReadMembership(http, host, ct);
        Assert.Equal(before.MembershipVersion, after.MembershipVersion);
        Assert.Equal(nameof(ClusterMemberRole.Voter), after.LocalRole);

        using HttpResponseMessage health = await http.GetAsync(host.RestUrl + "/v1/cluster/health", ct);
        Assert.Equal(HttpStatusCode.OK, health.StatusCode);

        GrpcTrySetKeyValueResponse set = await new KeyValuer.KeyValuerClient(channel).TrySetKeyValueAsync(
            new GrpcTrySetKeyValueRequest
            {
                Key = $"standalone-leave-{Guid.NewGuid():N}",
                Value = Google.Protobuf.ByteString.CopyFromUtf8("still-serving"),
                Flags = GrpcKeyValueFlags.Set,
                Durability = GrpcKeyValueDurability.Persistent
            },
            deadline: DateTime.UtcNow.Add(WriteBound),
            cancellationToken: ct);

        Assert.Equal(GrpcKeyValueResponseType.TypeSet, set.Type);
    }

    private static async Task<KahunaClusterMembershipResponse> ReadMembership(
        HttpClient http, KahunaTestHost host, CancellationToken ct)
    {
        KahunaClusterMembershipResponse? membership = JsonSerializer.Deserialize(
            await http.GetStringAsync(host.RestUrl + "/v1/cluster/membership", ct),
            KahunaJsonContext.Default.KahunaClusterMembershipResponse);

        Assert.NotNull(membership);
        return membership;
    }

    /// <summary>
    /// The refusal applies only to a roster where the local node is present and every other voter
    /// is a witness. Every other roster goes to consensus, which gives its own answer.
    /// </summary>
    [Theory]
    // A standalone roster, also when a drain left the node in the Leaving role.
    [InlineData(ClusterMemberRole.Voter, true, null, true)]
    [InlineData(ClusterMemberRole.Leaving, true, null, true)]
    // A learner holds no vote, so it does not make the removal safe.
    [InlineData(ClusterMemberRole.Voter, true, ClusterMemberRole.Learner, true)]
    // Another node votes: the removal leaves a voter that holds data.
    [InlineData(ClusterMemberRole.Voter, true, ClusterMemberRole.Voter, false)]
    // No witness in the roster: the last-voter check of consensus answers.
    [InlineData(ClusterMemberRole.Voter, false, ClusterMemberRole.Voter, false)]
    [InlineData(ClusterMemberRole.Voter, false, null, false)]
    // The roster does not hold the local node: consensus answers that it is not a member.
    [InlineData(null, true, null, false)]
    public async Task Leave_IsRefusedBeforeConsensus_OnlyWhenWitnessesWouldBeTheOnlyVoters(
        ClusterMemberRole? localRole, bool witnesses, ClusterMemberRole? otherRole, bool expectRefused)
    {
        ClusterMembership roster = new() { MembershipVersion = 7 };

        if (localRole is { } role)
            roster.Members.Add(new() { Endpoint = ScriptedRaft.LocalEndpoint, Role = role });

        if (witnesses)
        {
            foreach (RaftNode witness in EmbeddedRaftCommunication.Witnesses)
                roster.Members.Add(new() { Endpoint = witness.Endpoint, Role = ClusterMemberRole.Voter });
        }

        if (otherRole is { } other)
            roster.Members.Add(new() { Endpoint = "localhost:8081", Role = other });

        ScriptedRaft raft = new(roster, new(LeaveClusterOutcome.Committed, 8));

        LeaveClusterResult result = await ClusterLeave.ExecuteAsync(raft, TestContext.Current.CancellationToken);

        if (expectRefused)
        {
            Assert.Equal(LeaveClusterOutcome.RefusedInsufficientVoters, result.Outcome);
            Assert.Equal(7, result.MembershipVersion);
            Assert.Equal(0, raft.LeaveRequests);
        }
        else
        {
            Assert.Equal(LeaveClusterOutcome.Committed, result.Outcome);
            Assert.Equal(8, result.MembershipVersion);
            Assert.Equal(1, raft.LeaveRequests);
        }
    }

    [Fact]
    public async Task Leave_UninitializedNode_ReportsNotInitialized()
    {
        await using EmbeddedKahunaNode node = new(new()
        {
            Storage = "memory",
            WalStorage = "memory",
            InitialPartitions = 1
        }, loggerFactory);

        // Never started: the node has no committed roster, so it has no membership entry to remove.
        LeaveClusterResult result = await ClusterLeave.ExecuteAsync(
            node.Raft, TestContext.Current.CancellationToken);

        Assert.Equal(LeaveClusterOutcome.NotInitialized, result.Outcome);
        Assert.False(result.Left);
        Assert.Equal(StatusCodes.Status503ServiceUnavailable, ClusterLeave.ToStatusCode(result.Outcome));
        Assert.True(ClusterLeave.ToResponse(result).Retryable);
    }

    /// <summary>
    /// A caller sequencing removals branches on this answer, so a consensus-layer failure must
    /// arrive as an outcome rather than as an exception it cannot classify.
    /// </summary>
    [Fact]
    public async Task Leave_WhenConsensusThrows_ReportsOutcomeInsteadOfFailing()
    {
        LeaveClusterResult result = await ClusterLeave.ExecuteAsync(
            new ScriptedRaft(new InvalidOperationException("consensus is tearing down")),
            TestContext.Current.CancellationToken);

        Assert.Equal(LeaveClusterOutcome.NotInitialized, result.Outcome);
        Assert.False(result.Left);
    }

    [Fact]
    public async Task Leave_WhenCallerCancels_ReportsTimeoutRatherThanSuccess()
    {
        using CancellationTokenSource cts = new();
        await cts.CancelAsync();

        LeaveClusterResult result = await ClusterLeave.ExecuteAsync(
            new ScriptedRaft(new OperationCanceledException()), cts.Token);

        // Unresolved, never mistaken for a completed removal: the caller must re-read the roster.
        Assert.Equal(LeaveClusterOutcome.Timeout, result.Outcome);
        Assert.False(result.Left);
        Assert.Equal(StatusCodes.Status504GatewayTimeout, ClusterLeave.ToStatusCode(result.Outcome));
        Assert.True(ClusterLeave.ToResponse(result).Retryable);
    }

    [Theory]
    [InlineData(LeaveClusterOutcome.Committed, StatusCodes.Status200OK, true, false)]
    [InlineData(LeaveClusterOutcome.NotAMember, StatusCodes.Status200OK, true, false)]
    [InlineData(LeaveClusterOutcome.RefusedInsufficientVoters, StatusCodes.Status409Conflict, false, false)]
    [InlineData(LeaveClusterOutcome.NotInitialized, StatusCodes.Status503ServiceUnavailable, false, true)]
    [InlineData(LeaveClusterOutcome.NoLeader, StatusCodes.Status503ServiceUnavailable, false, true)]
    [InlineData(LeaveClusterOutcome.Timeout, StatusCodes.Status504GatewayTimeout, false, true)]
    // A drain refused because another is running clears on its own, so it must not answer 409 —
    // that code is this surface's contract for "never retry".
    [InlineData(LeaveClusterOutcome.RefusedDrainInProgress, StatusCodes.Status503ServiceUnavailable, false, true)]
    [InlineData(LeaveClusterOutcome.DrainTimedOut, StatusCodes.Status504GatewayTimeout, false, true)]
    // An eviction mid-request is reversed by auto-rejoin, so it is retryable and never "left".
    [InlineData(LeaveClusterOutcome.Evicted, StatusCodes.Status503ServiceUnavailable, false, true)]
    public void OutcomeMapping_IsStableAcrossTransports(
        LeaveClusterOutcome outcome, int expectedStatus, bool expectedLeft, bool expectedRetryable)
    {
        LeaveClusterResult result = new(outcome, 42);
        KahunaClusterLeaveResponse response = ClusterLeave.ToResponse(result);

        Assert.Equal(expectedStatus, ClusterLeave.ToStatusCode(outcome));
        Assert.Equal(expectedLeft, response.Left);
        Assert.Equal(expectedRetryable, response.Retryable);
        Assert.Equal(outcome.ToString(), response.Outcome);
        Assert.Equal(42, response.MembershipVersion);
        Assert.NotEmpty(response.Reason);
    }

    /// <summary>
    /// Every outcome needs its own explanation. A new one silently inheriting the catch-all
    /// "not confirmed before the deadline" text would tell an operator the opposite of what
    /// happened for a refusal or a rolled-back drain.
    /// </summary>
    [Fact]
    public void EveryLeaveOutcome_HasItsOwnReason()
    {
        LeaveClusterOutcome[] outcomes = Enum.GetValues<LeaveClusterOutcome>();
        HashSet<string> reasons = [.. outcomes.Select(ClusterLeave.ToReason)];

        Assert.Equal(outcomes.Length, reasons.Count);
    }

    /// <summary>
    /// The drain reported by consensus reaches the wire unchanged: an operator deciding whether the
    /// departing node's ranges kept their redundancy reads this flag, not the outcome name.
    /// </summary>
    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public void DrainedFlag_ReachesTheResponse(bool drained)
    {
        KahunaClusterLeaveResponse response =
            ClusterLeave.ToResponse(new(LeaveClusterOutcome.Committed, 7, drained));

        Assert.True(response.Left);
        Assert.Equal(drained, response.Drained);
    }

    /// <summary>
    /// An <see cref="IRaft"/> with a fixed roster and a fixed answer to a leave request: a failure,
    /// the way a node whose consensus layer is already tearing down would fail, or a result. It
    /// counts the leave requests it gets. Everything else throws so an unexpected dependency is
    /// visible.
    /// </summary>
    private sealed class ScriptedRaft : IRaft
    {
        private readonly Exception? failure;

        private readonly LeaveClusterResult answer;

        private readonly ClusterMembership roster;

        public ScriptedRaft(Exception failure)
        {
            this.failure = failure;
            roster = new();
        }

        public ScriptedRaft(ClusterMembership roster, LeaveClusterResult answer)
        {
            this.roster = roster;
            this.answer = answer;
        }

        public const string LocalEndpoint = "localhost:8080";

        public int LeaveRequests { get; private set; }

        public Task<LeaveClusterResult> RequestLeaveAsync(CancellationToken cancellationToken = default)
        {
            LeaveRequests++;

            return failure is null
                ? Task.FromResult(answer)
                : Task.FromException<LeaveClusterResult>(failure);
        }

        public ClusterMembership GetMembership() => roster;

        public bool IsInitialized => true;
        public bool Joined => true;
        public ClusterMemberRole LocalRole => ClusterMemberRole.Voter;
        public RaftConfiguration Configuration { get; } = new();
        public string GetLocalEndpoint() => LocalEndpoint;

        public Task LeaveCluster(bool dispose = false, CancellationToken cancellationToken = default) => throw new NotImplementedException();
        public Task JoinCluster(CancellationToken cancellationToken = default) => throw new NotImplementedException();
        public Task JoinCluster(IEnumerable<string> seeds, CancellationToken cancellationToken = default) => throw new NotImplementedException();

        public ValueTask<bool> AmILeaderQuick(int partitionId) => throw new NotImplementedException();
        public ValueTask<bool> AmILeader(int partitionId, CancellationToken cancellationToken) => throw new NotImplementedException();
        public ValueTask<bool> ConfirmLeadershipAsync(int partitionId, CancellationToken cancellationToken = default) => throw new NotImplementedException();
        public ValueTask<bool> ConfirmLocalApplicationAsync(int partitionId, CancellationToken cancellationToken = default) => throw new NotImplementedException();
        public IReadOnlyList<RaftReplica> GetPartitionReplicas(int partitionId) => throw new NotImplementedException();
        public int GetEffectiveReplicationFactor(int partitionId) => throw new NotImplementedException();
        public Task<RaftPartitionLifecycleResult> SetReplicationFactorAsync(int partitionId, int replicationFactor, CancellationToken ct = default) => throw new NotImplementedException();
        public ValueTask<string> WaitForLeader(int partitionId, CancellationToken cancellationToken) => throw new NotImplementedException();
        public Task UpdateNodes() => throw new NotImplementedException();
        public IList<RaftNode> GetNodes() => throw new NotImplementedException();
        public HLCTimestamp GetLastNodeActivity(string endpoint) => throw new NotImplementedException();
        public IReadOnlyList<string> GetActiveNodes(TimeSpan within) => throw new NotImplementedException();
        public Task Handshake(HandshakeRequest request) => throw new NotImplementedException();
        public void RequestVote(RequestVotesRequest request) => throw new NotImplementedException();
        public void Vote(VoteRequest request) => throw new NotImplementedException();
        public void AppendLogs(AppendLogsRequest request) => throw new NotImplementedException();
        public void CompleteAppendLogs(CompleteAppendLogsRequest request) => throw new NotImplementedException();
        public Task<RaftReplicationResult> ReplicateLogs(int partitionId, string type, byte[] data, bool autoCommit = true, long expectedGeneration = 0, long expectedTerm = 0, CancellationToken cancellationToken = default) => throw new NotImplementedException();
        public Task<RaftReplicationResult> ReplicateLogs(int partitionId, string type, IEnumerable<byte[]> logs, bool autoCommit = true, long expectedGeneration = 0, long expectedTerm = 0, CancellationToken cancellationToken = default) => throw new NotImplementedException();
        public Task<RaftBatchReplicationResult> ReplicateEntries(int partitionId, IReadOnlyList<RaftProposalEntry> entries, CancellationToken cancellationToken = default) => throw new NotImplementedException();
        public Task<RaftReplicationResult> ReplicateCheckpoint(int partitionId, CancellationToken cancellationToken = default) => throw new NotImplementedException();
        public Task<(bool success, RaftOperationStatus status, long commitLogId)> CommitLogs(int partitionId, HLCTimestamp ticketId, CancellationToken cancellationToken = default) => throw new NotImplementedException();
        public Task<(bool success, RaftOperationStatus status, long commitLogId)> RollbackLogs(int partitionId, HLCTimestamp ticketId, CancellationToken cancellationToken = default) => throw new NotImplementedException();
        public void SetMinRetainIndex(int partitionId, long index) => throw new NotImplementedException();
        public IDisposable AcquireRetentionHold(int partitionId, long index) => throw new NotImplementedException();
        public int GetLocalNodeId() => throw new NotImplementedException();
        public string GetLocalNodeName() => throw new NotImplementedException();
        public ValueTask<long?> GetFollowerLagAsync(int partitionId, string followerEndpoint) => throw new NotImplementedException();
        public ValueTask<string> WaitForLeaderStableAsync(int partitionId, TimeSpan minStableFor, CancellationToken cancellationToken = default) => throw new NotImplementedException();
        public ValueTask<string> WaitForLeaderStableAsync(int partitionId, TimeSpan minStableFor, TimeSpan timeout, CancellationToken cancellationToken = default) => throw new NotImplementedException();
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
        public long GetPartitionGeneration(int partitionId) => throw new NotImplementedException();
        public long GetPartitionTerm(int partitionId) => throw new NotImplementedException();
        public double GetPartitionLogOpsPerSecond(int partitionId) => throw new NotImplementedException();
        public int GetPartitionWalQueueDepth(int partitionId) => throw new NotImplementedException();
        public double GetPartitionCommitWaitMs(int partitionId) => throw new NotImplementedException();
        public long GetStaleProposedSkippedCount(int partitionId) => throw new NotImplementedException();
        public IReadOnlyList<RaftSnapshotStatus> GetSnapshotStatuses(int partitionId) => throw new NotImplementedException();

        public IReadOnlyList<RaftBackfillStatus> GetBackfillStatuses(int partitionId) => throw new NotImplementedException();

        public bool HostsPartition(int partitionId) => throw new NotImplementedException();
        public string? GetPartitionLeaderHint(int partitionId) => throw new NotImplementedException();
        public IDisposable HoldCommittedProposalRepliesForTesting(int partitionId, Action<HeldProposalReply> onHeld) => throw new NotImplementedException();
        public IDisposable SetSnapshotInstallGateForTesting(int partitionId, SnapshotInstallPhase phase, Func<SnapshotInstallSignal, ValueTask> gate) => throw new NotImplementedException();
        public Task<RaftOperationStatus> HoldConsumerAppliesForTesting(int partitionId, CancellationToken cancellationToken = default) => throw new NotImplementedException();
        public Task<RaftOperationStatus> ResumeConsumerAppliesForTesting(int partitionId, CancellationToken cancellationToken = default) => throw new NotImplementedException();
        public long GetCommitIndex(int partitionId) => throw new NotImplementedException();
        public IReadOnlyList<RaftPartitionRange> GetPartitionMap() => throw new NotImplementedException();
        public int GetPartitionKey(string partitionKey) => throw new NotImplementedException();
        public int GetPrefixPartitionKey(string prefixPartitionKey) => throw new NotImplementedException();
        public void RegisterStateMachineTransfer(IRaftStateMachineTransfer? transfer) => throw new NotImplementedException();
        public void RegisterSystemStateTransfer(IRaftSystemStateTransfer? transfer) => throw new NotImplementedException();
        public void RegisterPartitionStateTransfer(IRaftPartitionStateTransfer? transfer) => throw new NotImplementedException();

        public IWAL WalAdapter => throw new NotImplementedException();
        public ICommunication Communication => throw new NotImplementedException();
        public IDiscovery Discovery => throw new NotImplementedException();
        public HybridLogicalClock HybridLogicalClock => throw new NotImplementedException();
        public IRaftReadScheduler ReadScheduler => throw new NotImplementedException();
        public IRaftWalScheduler WalScheduler => throw new NotImplementedException();

        public event Action<int>? OnRestoreStarted { add { } remove { } }
        public event Action<int>? OnRestoreFinished { add { } remove { } }
        public event Action<int, RaftLog>? OnReplicationError { add { } remove { } }
        public event Func<int, RaftLog, Task<bool>>? OnLogRestored { add { } remove { } }
        public event Func<int, RaftLog, Task<bool>>? OnReplicationReceived { add { } remove { } }
        public event Func<int, string, Task<bool>>? OnLeaderChanged { add { } remove { } }
        public event Func<int, long, Task>? OnLeadershipLost { add { } remove { } }
        public event Action<IReadOnlyList<RaftPartitionRange>>? OnPartitionMapChanged { add { } remove { } }
        public event Action<ClusterMembership>? OnMembershipChanged { add { } remove { } }
    }
}
