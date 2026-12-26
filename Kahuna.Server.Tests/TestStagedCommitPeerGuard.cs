using Kahuna.Server.Communication.Internode;
using Kahuna.Server.KeyValues.Transactions;
using Kahuna.Server.KeyValues.Writes;
using Kahuna.Server.Replication;
using Kahuna.Server.Time;
using Kommander.System;
using Microsoft.Extensions.Logging.Abstractions;

namespace Kahuna.Server.Tests;

/// <summary>
/// The guard that lets a commit take one staged round only while every replica of its participants confirmed that it
/// applies the staged state, with a stub Raft and in-memory replicas.
/// </summary>
public sealed class TestStagedCommitPeerGuard
{
    private sealed class AnsweringNode : FakeKahunaBase, IKahuna
    {
        private int calls;

        public IReadOnlyList<string>? Answer { get; set; } = StagedCommitPeerGuard.AnswerOf(applyTimeValidation: true);

        public int Calls => Volatile.Read(ref calls);

        /// <summary>Runs inside a question, before its answer.</summary>
        public Action? OnAsked { get; set; }

        /// <summary>The answer from the question after this one on.</summary>
        public IReadOnlyList<string>? AnswerAfterNext { get; set; }

        public IReadOnlyList<string>? GetAppliedLogTypes()
        {
            OnAsked?.Invoke();

            IReadOnlyList<string>? answer = Answer;
            if (AnswerAfterNext is { } next)
            {
                Answer = next;
                AnswerAfterNext = null;
            }

            Interlocked.Increment(ref calls);
            return answer;
        }
    }

    private static readonly DurablePartitionPrepare[] Participants =
        [new DurablePartitionPrepare(1, [], []), new DurablePartitionPrepare(2, [], [])];

    private static (PeerGuardStubRaft Raft, MemoryInterNodeCommmunication Transport, Dictionary<string, AnsweringNode> Nodes) Group(params string[] replicas)
    {
        PeerGuardStubRaft raft = new() { LocalEndpoint = "self:1" };
        raft.Replicas = [new RaftReplica { Endpoint = "self:1" }, .. replicas.Select(e => new RaftReplica { Endpoint = e })];

        Dictionary<string, AnsweringNode> nodes = replicas.ToDictionary(e => e, _ => new AnsweringNode());
        MemoryInterNodeCommmunication transport = new();
        transport.SetNodes(nodes.ToDictionary(p => p.Key, p => (IKahuna)p.Value));
        return (raft, transport, nodes);
    }

    private static StagedCommitPeerGuard Guard(
        PeerGuardStubRaft raft, MemoryInterNodeCommmunication transport, bool enabled = true, bool singleProcess = false, int retryMs = 50, int refreshMs = 60_000) =>
        new(raft, transport, NullLogger<IKahuna>.Instance, NodeClock.System, enabled, singleProcess, TimeSpan.FromMilliseconds(retryMs), TimeSpan.FromMilliseconds(refreshMs));

    private static async Task WaitUntilAsync(Func<bool> condition, string what, int timeoutMs = 5_000)
    {
        long deadline = Environment.TickCount64 + timeoutMs;
        while (!condition())
        {
            if (Environment.TickCount64 > deadline)
                Assert.Fail("Timed out waiting until " + what);

            await Task.Delay(10, TestContext.Current.CancellationToken);
        }
    }

    [Fact]
    public void TurnedOff_ConfirmsNothing_AndAsksNobody()
    {
        (PeerGuardStubRaft raft, MemoryInterNodeCommmunication transport, _) = Group("a:1");
        using StagedCommitPeerGuard guard = Guard(raft, transport, enabled: false);

        Assert.False(guard.ConfirmedFor(Participants));
        Assert.Equal(0, guard.Asks);
    }

    [Fact]
    public void AGroupInOneProcess_AndAPartitionWithNoOtherReplica_AreConfirmedAtOnce()
    {
        (PeerGuardStubRaft raft, MemoryInterNodeCommmunication transport, _) = Group("witness:0");
        using (StagedCommitPeerGuard guard = Guard(raft, transport, singleProcess: true))
        {
            Assert.True(guard.ConfirmedFor(Participants));
            Assert.Equal(0, guard.Asks);
        }

        (raft, transport, _) = Group();
        using (StagedCommitPeerGuard guard = Guard(raft, transport))
        {
            Assert.True(guard.ConfirmedFor(Participants));
            Assert.Equal(0, guard.Asks);
        }
    }

    /// <summary>The first commit asks each replica once, whatever the number of participants, and a confirmed answer
    /// costs the later commits no call.</summary>
    [Fact]
    public async Task ConfirmsWhenEveryReplicaAnswered_ThenAsksNobody()
    {
        (PeerGuardStubRaft raft, MemoryInterNodeCommmunication transport, Dictionary<string, AnsweringNode> nodes) = Group("a:1", "b:1");
        using StagedCommitPeerGuard guard = Guard(raft, transport);

        Assert.False(guard.ConfirmedFor(Participants));
        await WaitUntilAsync(() => guard.ConfirmedFor(Participants), "the replicas confirm");

        for (int i = 0; i < 100; i++)
            Assert.True(guard.ConfirmedFor(Participants));

        Assert.All(nodes.Values, node => Assert.Equal(1, node.Calls));
        Assert.Equal(2, guard.Asks);
    }

    public static TheoryData<string> Refusals => ["unanswered", "older_build", "no_apply_time_validation"];

    /// <summary>A replica of an older build answers the log types only. So does a replica that does not validate at the
    /// apply, because it keeps no ledger that a staged prepare is judged against.</summary>
    [Theory]
    [MemberData(nameof(Refusals))]
    public async Task AReplicaThatDoesNotApplyIt_KeepsTwoRounds_UntilALaterAskConfirms(string refusal)
    {
        (PeerGuardStubRaft raft, MemoryInterNodeCommmunication transport, Dictionary<string, AnsweringNode> nodes) = Group("a:1", "b:1");
        nodes["b:1"].Answer = refusal switch
        {
            "unanswered" => null,
            "older_build" => OnePhaseBundlePeerGuard.AppliedLogTypes,
            _ => StagedCommitPeerGuard.AnswerOf(applyTimeValidation: false)
        };

        using StagedCommitPeerGuard guard = Guard(raft, transport);

        Assert.False(guard.ConfirmedFor(Participants));
        await WaitUntilAsync(() => nodes["b:1"].Calls >= 2 || guard.ConfirmedFor(Participants), "the replica is asked again");
        Assert.False(guard.ConfirmedFor(Participants));

        nodes["b:1"].Answer = StagedCommitPeerGuard.AnswerOf(applyTimeValidation: true);
        await WaitUntilAsync(() => guard.ConfirmedFor(Participants), "the replica confirms at a later ask");
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task ANewReplica_IsAskedBeforeTheNextStagedCommit(bool partitionMap)
    {
        (PeerGuardStubRaft raft, MemoryInterNodeCommmunication transport, Dictionary<string, AnsweringNode> nodes) = Group("a:1");
        using StagedCommitPeerGuard guard = Guard(raft, transport);

        guard.ConfirmedFor(Participants);
        await WaitUntilAsync(() => guard.ConfirmedFor(Participants), "confirmed");

        AnsweringNode learner = new() { Answer = OnePhaseBundlePeerGuard.AppliedLogTypes };
        transport.SetNodes(new Dictionary<string, IKahuna> { ["a:1"] = nodes["a:1"], ["c:1"] = learner });
        raft.Replicas = [.. raft.Replicas, new RaftReplica { Endpoint = "c:1", Role = RaftReplicaRole.Learner }];

        if (partitionMap)
            raft.RaisePartitionMapChanged();
        else
            raft.RaiseMembershipChanged();

        Assert.False(guard.ConfirmedFor(Participants));
        await WaitUntilAsync(() => learner.Calls >= 1, "the learner is asked");
        Assert.False(guard.ConfirmedFor(Participants));
    }

    /// <summary>A replica that started again on an older build is found by the ask after the refresh interval.</summary>
    [Fact]
    public async Task AConfirmation_IsAskedAgainAfterTheRefreshInterval()
    {
        (PeerGuardStubRaft raft, MemoryInterNodeCommmunication transport, Dictionary<string, AnsweringNode> nodes) = Group("a:1");
        using StagedCommitPeerGuard guard = Guard(raft, transport, refreshMs: 100);

        guard.ConfirmedFor(Participants);
        await WaitUntilAsync(() => guard.ConfirmedFor(Participants), "confirmed");

        nodes["a:1"].Answer = OnePhaseBundlePeerGuard.AppliedLogTypes;
        await WaitUntilAsync(() => !guard.ConfirmedFor(Participants), "the refresh finds the refusal");
    }

    [Fact]
    public void TheAnswer_KeepsEveryLogType()
    {
        Assert.Equal(OnePhaseBundlePeerGuard.AppliedLogTypes, StagedCommitPeerGuard.AnswerOf(applyTimeValidation: false));
        Assert.Equal([.. OnePhaseBundlePeerGuard.AppliedLogTypes, StagedCommitPeerGuard.Capability], StagedCommitPeerGuard.AnswerOf(applyTimeValidation: true));
    }

    /// <summary>A replica leaves, and another node joins at its address with a build that does not apply the staged
    /// state. The confirmation of the first node is not one of the second.</summary>
    [Fact]
    public async Task ANodeThatJoinsAtTheAddressOfAnotherOne_IsAskedAgain()
    {
        (PeerGuardStubRaft raft, MemoryInterNodeCommmunication transport, Dictionary<string, AnsweringNode> nodes) = Group("a:1");
        using StagedCommitPeerGuard guard = Guard(raft, transport);
        await WaitUntilAsync(() => guard.ConfirmedFor(Participants), "confirmed");

        List<RaftReplica> before = raft.Replicas;
        raft.Replicas = [new RaftReplica { Endpoint = "self:1" }];
        raft.RaiseMembershipChanged();
        Assert.True(guard.ConfirmedFor(Participants));

        AnsweringNode replacement = new() { Answer = OnePhaseBundlePeerGuard.AppliedLogTypes };
        transport.SetNodes(new Dictionary<string, IKahuna> { ["a:1"] = replacement });
        raft.Replicas = before;
        raft.RaiseMembershipChanged();

        Assert.False(guard.ConfirmedFor(Participants));
        await WaitUntilAsync(() => replacement.Calls >= 1, "the new node is asked");
        Assert.False(guard.ConfirmedFor(Participants));

        replacement.Answer = StagedCommitPeerGuard.AnswerOf(applyTimeValidation: true);
        await WaitUntilAsync(() => guard.ConfirmedFor(Participants), "the new node confirms");
    }

    /// <summary>The members change while the answer of the earlier node is on its way.</summary>
    [Fact]
    public async Task AnAnswerFromBeforeAChangeOfTheMembers_ConfirmsNothing()
    {
        (PeerGuardStubRaft raft, MemoryInterNodeCommmunication transport, Dictionary<string, AnsweringNode> nodes) = Group("a:1");
        using StagedCommitPeerGuard guard = Guard(raft, transport);

        // The change lands inside the question, before its answer returns.
        nodes["a:1"].OnAsked = () =>
        {
            nodes["a:1"].OnAsked = null;
            nodes["a:1"].AnswerAfterNext = OnePhaseBundlePeerGuard.AppliedLogTypes;
            raft.RaiseMembershipChanged();
        };

        Assert.False(guard.ConfirmedFor(Participants));

        await WaitUntilAsync(() =>
        {
            Assert.False(guard.ConfirmedFor(Participants));
            return nodes["a:1"].Calls >= 2;
        }, "the node is asked again");

        Assert.False(guard.ConfirmedFor(Participants));
    }

    /// <summary>A move of replicas between the same nodes asks nobody again.</summary>
    [Fact]
    public async Task AChangeOfThePartitionMap_KeepsTheConfirmations()
    {
        (PeerGuardStubRaft raft, MemoryInterNodeCommmunication transport, Dictionary<string, AnsweringNode> nodes) = Group("a:1", "b:1");
        using StagedCommitPeerGuard guard = Guard(raft, transport);
        await WaitUntilAsync(() => guard.ConfirmedFor(Participants), "confirmed");

        raft.RaisePartitionMapChanged();
        Assert.True(guard.ConfirmedFor(Participants));
        Assert.All(nodes.Values, static node => Assert.Equal(1, node.Calls));
    }

    /// <summary>After a pause with no commits the last confirmation is too old to rely on.</summary>
    [Fact]
    public async Task AnOldConfirmation_DoesNotCount_UntilTheReplicaAnswersAgain()
    {
        (PeerGuardStubRaft raft, MemoryInterNodeCommmunication transport, Dictionary<string, AnsweringNode> nodes) = Group("a:1");
        using StagedCommitPeerGuard guard = Guard(raft, transport, refreshMs: 20);
        await WaitUntilAsync(() => guard.ConfirmedFor(Participants), "confirmed");

        int asked = nodes["a:1"].Calls;
        await Task.Delay(400, TestContext.Current.CancellationToken);
        Assert.Equal(asked, nodes["a:1"].Calls);

        Assert.False(guard.ConfirmedFor(Participants));
        await WaitUntilAsync(() => guard.ConfirmedFor(Participants), "confirmed again");
    }
}
