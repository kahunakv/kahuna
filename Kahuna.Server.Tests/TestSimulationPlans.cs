using System.Diagnostics;
using Kahuna.Server.Tests.Simulation.History;
using Kahuna.Server.Tests.Simulation.Plans;
using Kommander.Simulation.Plans;
using Kommander.Simulation.Shrinking;
using Microsoft.Extensions.Logging;

namespace Kahuna.Server.Tests;

/// <summary>
/// Simulation plans on each push: one plan generated from a fixed seed, and every plan of the regression corpus.
/// A failed run writes its plan to <c>TestResults/dst</c>, so it can be replayed and shrunk.
/// </summary>
[Trait("Category", "DSTSmoke")]
public sealed class TestSimulationPlans
{
    /// <summary>The folder of the regression corpus, copied beside the test binary.</summary>
    internal static readonly string CorpusDirectory = Path.Combine(AppContext.BaseDirectory, "Simulation", "Regressions");

    /// <summary>Where a failed run writes its plan and its shrunk plan.</summary>
    internal static readonly string ArtifactDirectory = Path.Combine(AppContext.BaseDirectory, "..", "..", "..", "TestResults", "dst");

    /// <summary>
    /// The journal text that shows that a corpus plan reached the state it is kept for, and the fewest lines with it. A
    /// plan that misses its state passes every check and covers nothing. The other plans that arm a node have a test of
    /// their own.
    /// </summary>
    private static readonly Dictionary<string, (string Text, int AtLeast)> CorpusTargets = new(StringComparer.Ordinal)
    {
        // Node 2 crashes with a prepared transaction, so its restart follows a crash while the lock leases run.
        ["coordinator-crash-and-restart-keep-lock-leases.plan.txt"] = ("crash coordinator node 2 with transaction", 1),

        // The intents of an abandoned transfer block the final bank read for about 15 simulated seconds. The read runs
        // once in each second, and each refused read writes one line.
        ["staged-intent-of-a-lost-session-holds-its-lease.plan.txt"] = ("Concurrent write intent detected on read key bank", 10),

        // Node 1 is cut off from node 2 and coordinates a transfer that stages a write on node 2, is refused on its own
        // key, and rolls back. The rollback cannot reach node 2, and the client does not send it again. The staged intent
        // then blocks the final bank read after the links heal, until its lease of 15 seconds ends.
        ["rollback-of-a-cut-off-coordinator-leaves-a-staged-intent.plan.txt"] = ("Concurrent write intent detected on read key bank", 10),
    };

    private readonly ITestOutputHelper output;

    public TestSimulationPlans(ITestOutputHelper output) => this.output = output;

    [Fact]
    public async Task GeneratedPlan_FixedSeed_PassesEveryCheck()
    {
        using CancellationTokenSource deadline = CancellationTokenSource.CreateLinkedTokenSource(TestContext.Current.CancellationToken);
        deadline.CancelAfter(TimeSpan.FromMinutes(6));

        const int seed = 101;
        Stopwatch real = Stopwatch.StartNew();
        KahunaPlanResult result = await KahunaPlanRunner.RunGeneratedAsync(seed, 40, KahunaPlanMix.Default, null, deadline.Token);

        Report(output, seed, KahunaPlanMix.Default, result, real.Elapsed);

        if (!result.Passed)
            Assert.Fail($"Seed {seed} failed with {result.Signature}: {result.Error}\nPlan: {WritePlan(seed, KahunaPlanMix.Default, result, "smoke")}");
    }

    [Fact]
    public async Task RegressionCorpus_EveryPlanReplays()
    {
        IReadOnlyList<PlanFile<KahunaActionKind>> corpus = PlanCorpus.Load<KahunaActionKind>(CorpusDirectory);
        Assert.NotEmpty(corpus);
        HashSet<string> replayed = new(StringComparer.Ordinal);

        foreach (PlanFile<KahunaActionKind> plan in corpus)
        {
            using CancellationTokenSource deadline = CancellationTokenSource.CreateLinkedTokenSource(TestContext.Current.CancellationToken);
            deadline.CancelAfter(TimeSpan.FromMinutes(6));

            KahunaPlanMix mix = KahunaPlanMix.FromHeader(plan.Header);
            Stopwatch real = Stopwatch.StartNew();
            KahunaPlanResult result = await KahunaPlanRunner.RunPlanAsync((int)plan.Seed, plan.Actions, mix, null, deadline.Token);

            output.WriteLine($"{plan.Name}:");
            Report(output, (int)plan.Seed, mix, result, real.Elapsed);

            if (!result.Passed)
                Assert.Fail($"Regression plan {plan.Name} failed with {result.Signature}: {result.Error}");

            if (CorpusTargets.TryGetValue(plan.Name, out (string Text, int AtLeast) target))
            {
                int reached = result.Journal.Count(line => line.Contains(target.Text, StringComparison.Ordinal));

                Assert.True(
                    reached >= target.AtLeast,
                    $"Regression plan {plan.Name} has {reached} journal lines with \"{target.Text}\", and needs {target.AtLeast}.\n{string.Join("\n", result.Journal)}");
            }

            replayed.Add(plan.Name);
        }

        // A renamed plan must not lose its target.
        Assert.Subset(replayed, CorpusTargets.Keys.ToHashSet(StringComparer.Ordinal));
    }

    [Fact]
    public async Task CoordinatorCrashPlan_CrashesTheCoordinatorAtItsDecisionBarrier_AndEveryCheckPasses()
    {
        using CancellationTokenSource deadline = CancellationTokenSource.CreateLinkedTokenSource(TestContext.Current.CancellationToken);
        deadline.CancelAfter(TimeSpan.FromMinutes(6));

        PlanFile<KahunaActionKind> plan = PlanCorpus.Read<KahunaActionKind>(Path.Combine(CorpusDirectory, "coordinator-crash-under-skew.plan.txt"));
        KahunaPlanMix mix = KahunaPlanMix.FromHeader(plan.Header);

        Stopwatch real = Stopwatch.StartNew();
        KahunaPlanResult result = await KahunaPlanRunner.RunPlanAsync((int)plan.Seed, plan.Actions, mix, null, deadline.Token);
        Report(output, (int)plan.Seed, mix, result, real.Elapsed);

        foreach (string line in result.Journal.Where(line => line.Contains("transfer leader", StringComparison.Ordinal)
            || line.Contains("snapshot hold", StringComparison.Ordinal)
            || line.Contains("crash", StringComparison.Ordinal)))
            output.WriteLine(line);

        output.WriteLine("calls: " + result.Calls);
        Assert.True(result.Passed, $"The plan failed with {result.Signature}: {result.Error}");

        // A client node forwards an interactive commit to the node of the session, so the coordinator is the leader of
        // the session partition. The leader transfers put the two data partitions on nodes 1 and 2, so each transfer
        // has participants on two partitions and finalizes in two phases. Both nodes are armed, because the partition
        // that holds a session is not fixed. The crashed transaction reaches one outcome on every node.
        Assert.Contains(result.Journal, line => line.Contains("prepared and undecided", StringComparison.Ordinal));
        Assert.Contains(result.Journal, line => line.Contains("after its coordinator crash", StringComparison.Ordinal));
        Assert.Contains(result.Journal, line => line.Contains("snapshot hold through node 0", StringComparison.Ordinal));
    }

    /// <summary>
    /// Every node commits in one staged round. A coordinator crashes after its client got the answer and before the
    /// decision, and later one crashes while its round is on its way. The run checks that the answered transaction is
    /// committed on every node, that the other one has one outcome, and that the balances add up.
    /// </summary>
    [Fact]
    public async Task StagedCommitPlan_CrashesTheCoordinatorAfterItsAnswerAndInsideItsRound_AndEveryCheckPasses()
    {
        using CancellationTokenSource deadline = CancellationTokenSource.CreateLinkedTokenSource(TestContext.Current.CancellationToken);
        deadline.CancelAfter(TimeSpan.FromMinutes(6));

        PlanFile<KahunaActionKind> plan = PlanCorpus.Read<KahunaActionKind>(Path.Combine(CorpusDirectory, "coordinator-crashes-around-a-staged-round.plan.txt"));
        KahunaPlanMix mix = KahunaPlanMix.FromHeader(plan.Header);
        Assert.True(mix.StagedCommits);

        Stopwatch real = Stopwatch.StartNew();
        KahunaPlanResult result = await KahunaPlanRunner.RunPlanAsync((int)plan.Seed, plan.Actions, mix, null, deadline.Token);
        Report(output, (int)plan.Seed, mix, result, real.Elapsed);

        foreach (string line in result.Journal.Where(line => line.Contains("crash", StringComparison.Ordinal)))
            output.WriteLine(line);

        Assert.True(result.Passed, $"The plan failed with {result.Signature}: {result.Error}");
        Assert.Contains(result.Journal, line => line.Contains("answered as committed and undecided", StringComparison.Ordinal));
        Assert.Contains(result.Journal, line => line.Contains("inside its round", StringComparison.Ordinal));
        Assert.Contains(result.Journal, line => line.Contains("after its coordinator crash", StringComparison.Ordinal) && line.Contains("Commit, 0 intents", StringComparison.Ordinal));
    }

    [Fact]
    public async Task GeneratedPlan_WithStagedCommits_PassesEveryCheck()
    {
        using CancellationTokenSource deadline = CancellationTokenSource.CreateLinkedTokenSource(TestContext.Current.CancellationToken);
        deadline.CancelAfter(TimeSpan.FromMinutes(6));

        const int seed = 102;
        KahunaPlanMix mix = KahunaPlanMix.ForSeed(seed);
        Assert.True(mix.StagedCommits);

        Stopwatch real = Stopwatch.StartNew();
        KahunaPlanResult result = await KahunaPlanRunner.RunGeneratedAsync(seed, 40, mix, null, deadline.Token);
        Report(output, seed, mix, result, real.Elapsed);

        if (!result.Passed)
            Assert.Fail($"Seed {seed} failed with {result.Signature}: {result.Error}\nPlan: {WritePlan(seed, mix, result, "smoke-staged")}");
    }

    /// <summary>
    /// Transfers over three accounts write with a wait limit, so their writes wait for each other on the leaders. The
    /// plan crashes, pauses and isolates nodes, moves leaders, splits and merges the range of the accounts, and loses
    /// and repeats calls between the nodes. The balances then add up, every call that a client abandoned ended, and no
    /// node holds a write that waits.
    /// </summary>
    [Theory]
    [InlineData(201, false)]
    [InlineData(202, true)]
    public async Task GeneratedPlan_WithWaitingTransfers_PassesEveryCheck_AndLeavesNoWriteThatWaits(int seed, bool rangeMoves)
    {
        using CancellationTokenSource deadline = CancellationTokenSource.CreateLinkedTokenSource(TestContext.Current.CancellationToken);
        deadline.CancelAfter(TimeSpan.FromMinutes(6));

        KahunaPlanMix mix = KahunaPlanMix.WaitingTransfersOnly with { RangeMoves = rangeMoves };

        Stopwatch real = Stopwatch.StartNew();
        KahunaPlanResult result = await KahunaPlanRunner.RunGeneratedAsync(seed, 80, mix, null, deadline.Token);
        Report(output, seed, mix, result, real.Elapsed);

        AssertRequestsWaited(seed, mix, result, "smoke-waiting");
    }

    /// <summary>
    /// Transfers and reads of three accounts take their locks with a wait limit and have no read validation. The faults are
    /// those of the plans above. With range moves some of the transfers write with a wait and take no lock, so both kinds
    /// of requests stand in one queue. The balances then add up, no node lost a lock that its holder kept, and no node
    /// holds a request that waits.
    /// </summary>
    [Theory]
    [InlineData(203, false)]
    [InlineData(204, true)]
    public async Task GeneratedPlan_WithWaitingLockRequests_PassesEveryCheck_AndLeavesNoRequestThatWaits(int seed, bool rangeMoves)
    {
        using CancellationTokenSource deadline = CancellationTokenSource.CreateLinkedTokenSource(TestContext.Current.CancellationToken);
        deadline.CancelAfter(TimeSpan.FromMinutes(6));

        KahunaPlanMix mix = KahunaPlanMix.WaitingLocksOnly with { RangeMoves = rangeMoves, WaitingTransfers = rangeMoves };

        Stopwatch real = Stopwatch.StartNew();
        KahunaPlanResult result = await KahunaPlanRunner.RunGeneratedAsync(seed, 80, mix, null, deadline.Token);
        Report(output, seed, mix, result, real.Elapsed);
        AssertRequestsWaited(seed, mix, result, "smoke-waiting-locks");
    }

    /// <summary>Asserts that the run passed and that it covered requests that wait.</summary>
    private void AssertRequestsWaited(int seed, KahunaPlanMix mix, KahunaPlanResult result, string name)
    {
        string? waits = result.Journal.FirstOrDefault(line => line.Contains("waiting requests: ", StringComparison.Ordinal));
        output.WriteLine(waits ?? "no count of the waiting requests");

        if (!result.Passed)
            Assert.Fail($"Seed {seed} failed with {result.Signature}: {result.Error}\nPlan: {WritePlan(seed, mix, result, name)}");

        Assert.NotNull(waits);
        Assert.DoesNotContain("at most 0 at once", waits, StringComparison.Ordinal);
    }

    /// <summary>
    /// Nodes 1 and 2 lead the two data partitions. Node 1 is armed to crash after the claim of the next two-phase
    /// transaction that it finalizes. The plan names node 1 as the coordinator of its transfers, so the first one that
    /// claims its intents crashes it. The crashed transaction leaves claimed intents, which ignore their lease, on the
    /// keys of node 2, and no node holds its session. Without a release the claims last to the session ceiling (330 s),
    /// and the final reads fail. The orphan check of a claimed key writes the abort of the lost session at the record
    /// anchor and drops the claims, so the final reads succeed.
    /// </summary>
    [Fact]
    public async Task CrashAfterClaimPlan_CrashesTheCoordinatorAfterItsClaim_AndEveryCheckPasses()
    {
        using CancellationTokenSource deadline = CancellationTokenSource.CreateLinkedTokenSource(TestContext.Current.CancellationToken);
        deadline.CancelAfter(TimeSpan.FromMinutes(6));

        PlanFile<KahunaActionKind> plan = PlanCorpus.Read<KahunaActionKind>(Path.Combine(CorpusDirectory, "coordinator-crash-after-the-claim.plan.txt"));
        KahunaPlanMix mix = KahunaPlanMix.FromHeader(plan.Header);

        Stopwatch real = Stopwatch.StartNew();
        KahunaPlanResult result = await KahunaPlanRunner.RunPlanAsync((int)plan.Seed, plan.Actions, mix, null, deadline.Token);
        Report(output, (int)plan.Seed, mix, result, real.Elapsed);

        foreach (string line in result.Journal.Where(line => line.Contains("crash", StringComparison.Ordinal)
            || line.Contains("restart", StringComparison.Ordinal)
            || line.Contains("bank read", StringComparison.Ordinal)))
            output.WriteLine(line);

        Assert.True(result.Passed, $"The plan failed with {result.Signature}: {result.Error}");
        Assert.Contains(result.Journal, line => line.Contains("claimed and not prepared", StringComparison.Ordinal));
        Assert.Contains(result.Journal, line => line.Contains("after its coordinator crash", StringComparison.Ordinal));
    }

    /// <summary>
    /// The same crash, and node 1 stays down until every read of the plan ended. Node 1 cannot say whether it holds the
    /// session of a claimed intent, so the check goes to the record at the anchor with no answer from it. The balances
    /// are then read through both nodes that run.
    /// </summary>
    [Fact]
    public async Task CrashAfterClaimPlan_WithACoordinatorThatStaysDown_ServesEveryAccountBeforeTheRepair()
    {
        using CancellationTokenSource deadline = CancellationTokenSource.CreateLinkedTokenSource(TestContext.Current.CancellationToken);
        deadline.CancelAfter(TimeSpan.FromMinutes(6));

        using RecordingLogProvider recorder = new();
        using ILoggerFactory loggerFactory = TestLogFactory.Create(output, LogLevel.Error, quietKommander: true, recorder: recorder);

        PlanFile<KahunaActionKind> plan = PlanCorpus.Read<KahunaActionKind>(Path.Combine(CorpusDirectory, "coordinator-crash-after-the-claim-stays-down.plan.txt"));
        KahunaPlanMix mix = KahunaPlanMix.FromHeader(plan.Header);

        Stopwatch real = Stopwatch.StartNew();
        KahunaPlanResult result = await KahunaPlanRunner.RunPlanAsync((int)plan.Seed, plan.Actions, mix, loggerFactory, deadline.Token);
        Report(output, (int)plan.Seed, mix, result, real.Elapsed);

        string[] beforeRepair = [.. result.Journal.TakeWhile(line => !line.Contains("repair every open fault", StringComparison.Ordinal))];

        foreach (string line in beforeRepair.Where(line => line.Contains("crash", StringComparison.Ordinal) || line.Contains("bank read", StringComparison.Ordinal)))
            output.WriteLine(line);

        Assert.True(result.Passed, $"The plan failed with {result.Signature}: {result.Error}");
        Assert.True(beforeRepair.Length < result.Journal.Count, "the journal does not name the repair");
        Assert.Contains(beforeRepair, line => line.Contains("claimed and not prepared", StringComparison.Ordinal));
        Assert.Contains(beforeRepair, line => line.EndsWith("bank read through node 0: committed", StringComparison.Ordinal));
        Assert.Contains(beforeRepair, line => line.EndsWith("bank read through node 2: committed", StringComparison.Ordinal));
        Assert.NotEmpty(recorder.Containing("Claimed write intent on "));
    }

    /// <summary>
    /// Node 1 stays alive, and its calls to and from node 2 fail from the claim of its next two-phase transaction. Node
    /// 2 leads a written key and cannot ask node 1 for the session, so its check aborts the transaction at the anchor
    /// and drops its claim there. Node 1 keeps the claims on the keys that it leads, because it answers for its session.
    /// Its client sends the commit again all the time. After the links heal, the transaction has one outcome, every
    /// account is read, and the balances add up.
    /// </summary>
    [Fact]
    public async Task CutAfterClaimPlan_WithACoordinatorThatIsAlive_AbortsItsTransaction_AndTheBalancesAddUp()
    {
        using CancellationTokenSource deadline = CancellationTokenSource.CreateLinkedTokenSource(TestContext.Current.CancellationToken);
        deadline.CancelAfter(TimeSpan.FromMinutes(6));

        using RecordingLogProvider recorder = new();
        using ILoggerFactory loggerFactory = TestLogFactory.Create(output, LogLevel.Error, quietKommander: true, recorder: recorder);

        PlanFile<KahunaActionKind> plan = PlanCorpus.Read<KahunaActionKind>(Path.Combine(CorpusDirectory, "live-coordinator-cut-off-after-the-claim.plan.txt"));
        KahunaPlanMix mix = KahunaPlanMix.FromHeader(plan.Header);

        Stopwatch real = Stopwatch.StartNew();
        KahunaPlanResult result = await KahunaPlanRunner.RunPlanAsync((int)plan.Seed, plan.Actions, mix, loggerFactory, deadline.Token);
        Report(output, (int)plan.Seed, mix, result, real.Elapsed);

        string[] beforeHeal = [.. result.Journal.TakeWhile(line => !line.EndsWith("heal node 1", StringComparison.Ordinal))];

        foreach (string line in result.Journal.Where(line => line.Contains("cut node", StringComparison.Ordinal)
            || line.Contains("heal node", StringComparison.Ordinal)
            || line.Contains("transfer H", StringComparison.Ordinal)
            || line.Contains("bank read", StringComparison.Ordinal)))
            output.WriteLine(line);

        foreach ((_, string message) in recorder.Containing("rite intent on "))
            output.WriteLine(message);

        Assert.True(result.Passed, $"The plan failed with {result.Signature}: {result.Error}");
        Assert.True(beforeHeal.Length < result.Journal.Count, "the journal does not name the heal");
        Assert.Contains(beforeHeal, line => line.Contains("cut node 1 from node 2 after the claim", StringComparison.Ordinal));
        Assert.DoesNotContain(result.Journal, line => line.Contains("crash node", StringComparison.Ordinal));
        Assert.Contains(recorder.Containing("Claimed write intent on "), line => line.Message.Contains("no clear answer came from", StringComparison.Ordinal));
    }

    /// <summary>
    /// Every key-value workload writes to one key space that routes by key range. The plan splits that space twice
    /// while registers, lists, transfers and snapshot writes run, so their keys move to new partitions, and then
    /// merges it back twice. Each split and each merge must take effect: a run in which every move failed would check
    /// nothing about the moves.
    /// </summary>
    [Fact]
    public async Task RangeMovesPlan_SplitsAndMergesTheRangedKeySpaceUnderTheWorkloads_AndEveryCheckPasses()
    {
        using CancellationTokenSource deadline = CancellationTokenSource.CreateLinkedTokenSource(TestContext.Current.CancellationToken);
        deadline.CancelAfter(TimeSpan.FromMinutes(6));

        PlanFile<KahunaActionKind> plan = PlanCorpus.Read<KahunaActionKind>(Path.Combine(CorpusDirectory, "range-splits-and-merges-under-the-workloads.plan.txt"));
        KahunaPlanMix mix = KahunaPlanMix.FromHeader(plan.Header);
        Assert.True(mix.RangeMoves);

        Stopwatch real = Stopwatch.StartNew();
        KahunaPlanResult result = await KahunaPlanRunner.RunPlanAsync((int)plan.Seed, plan.Actions, mix, null, deadline.Token);
        Report(output, (int)plan.Seed, mix, result, real.Elapsed);

        foreach (string line in result.Journal.Where(line => line.Contains("split ", StringComparison.Ordinal)
            || line.Contains("merge pass", StringComparison.Ordinal)
            || line.Contains("register key range", StringComparison.Ordinal)))
            output.WriteLine(line);

        Assert.True(result.Passed, $"The plan failed with {result.Signature}: {result.Error}");

        // The split points in ordinal order are the bank, list, register and snapshot keys, so value 2 is kv/bank2 and
        // value 7 is kv/reg0. A split refuses a cut that leaves a half with no key, so both cuts fall between keys that
        // the setup of the bank and the first register write wrote.
        Assert.Contains(result.Journal, line => line.Contains("split kv at kv/bank2 through node", StringComparison.Ordinal) && line.Contains(": Succeeded", StringComparison.Ordinal));
        Assert.Contains(result.Journal, line => line.Contains("split kv at kv/reg0 through node", StringComparison.Ordinal) && line.Contains(": Succeeded", StringComparison.Ordinal));
        Assert.Equal(2, result.Journal.Count(line => line.Contains("merge pass through node", StringComparison.Ordinal) && line.EndsWith(": 1 merge(s)", StringComparison.Ordinal)));
    }

    /// <summary>
    /// The plan splits the ranged key space, so the lists are in the upper range, on partition 3. Partition 1 keeps the
    /// lower range, which holds the first key of the key space. Node 0 takes the leadership of both partitions. A
    /// transaction then reads the two lists under Shared range locks and waits one simulated second. In that time
    /// partition 1 moves to node 1. Node 0 still leads partition 3, so it must keep the locks, which are in its memory
    /// only. A second transaction then asks for an Exclusive lock on one of the lists, and node 0 must refuse it.
    /// <para>A node that drops the locks of the whole key space with partition 1 fails the run twice: the check of
    /// held range locks fails at the step of the move, and without that check the two transactions commit and the
    /// list-append checker reports a cycle.</para>
    /// </summary>
    [Fact]
    public async Task LeaderMoveOfASiblingRange_KeepsTheRangeLocksOfAWaitingTransaction_AndEveryCheckPasses()
    {
        using CancellationTokenSource deadline = CancellationTokenSource.CreateLinkedTokenSource(TestContext.Current.CancellationToken);
        deadline.CancelAfter(TimeSpan.FromMinutes(6));

        PlanFile<KahunaActionKind> plan = PlanCorpus.Read<KahunaActionKind>(Path.Combine(CorpusDirectory, "leader-move-of-a-sibling-range-under-a-held-range-lock.plan.txt"));
        KahunaPlanMix mix = KahunaPlanMix.FromHeader(plan.Header);
        Assert.True(mix.RangeMoves);
        Assert.True(mix.LockedAppends);

        Stopwatch real = Stopwatch.StartNew();
        KahunaPlanResult result = await KahunaPlanRunner.RunPlanAsync((int)plan.Seed, plan.Actions, mix, null, deadline.Token);
        Report(output, (int)plan.Seed, mix, result, real.Elapsed);

        foreach (string line in result.Journal.Where(line => line.Contains("split ", StringComparison.Ordinal)
            || line.Contains("transfer leader", StringComparison.Ordinal)
            || line.Contains("range lock", StringComparison.Ordinal)
            || line.Contains("locked append", StringComparison.Ordinal)))
            output.WriteLine(line);

        Assert.True(result.Passed, $"The plan failed with {result.Signature}: {result.Error}");

        // The split points in ordinal order are the four accounts and the two lists, so value 2 is kv/bank2.
        Assert.Contains(result.Journal, line => line.Contains("split kv at kv/bank2 through node", StringComparison.Ordinal)
            && line.Contains(": Succeeded, partition 3,", StringComparison.Ordinal));

        // Node 0 leads both partitions before the move: each transfer to it took effect or found it the leader.
        foreach (int partitionId in new[] { 1, 3 })
        {
            Assert.Contains(result.Journal, line => line.Contains($"transfer leader of partition {partitionId} ", StringComparison.Ordinal)
                && (line.EndsWith("to node 0: Success", StringComparison.Ordinal) || line.EndsWith("to node 0: skipped, leader 0", StringComparison.Ordinal)));
        }

        Assert.Contains(result.Journal, line => line.EndsWith("transfer leader of partition 1 from node 0 to node 1: Success", StringComparison.Ordinal));

        // The second transaction is refused, and the first one commits: eight setup and final transactions, and it.
        Assert.Contains(result.Journal, line => line.Contains("Exclusive range lock on kv/list1 in", StringComparison.Ordinal)
            && line.Contains("answered AlreadyLocked, holder", StringComparison.Ordinal));
        Assert.Contains("appends 10 (ok 9, fail 1, unknown 0)", result.Histories, StringComparison.Ordinal);
    }

    /// <summary>
    /// The plan splits the ranged key space at the second list, so that list is the first key of the upper range. The
    /// two ranges then have different leaders. A transaction reads both lists under Shared range locks of one key each
    /// and waits. A second transaction reads the first list and writes the second one, and must be refused.
    /// <para>A lock that goes to the partition of the lower range protects nothing. The two transactions then commit,
    /// and the list-append checker reports a cycle.</para>
    /// </summary>
    [Fact]
    public async Task RangeLockOnTheFirstKeyOfARange_RefusesTheOtherTransaction_AndEveryCheckPasses()
    {
        using CancellationTokenSource deadline = CancellationTokenSource.CreateLinkedTokenSource(TestContext.Current.CancellationToken);
        deadline.CancelAfter(TimeSpan.FromMinutes(6));

        PlanFile<KahunaActionKind> plan = PlanCorpus.Read<KahunaActionKind>(Path.Combine(CorpusDirectory, "range-lock-on-the-first-key-of-a-range.plan.txt"));
        KahunaPlanMix mix = KahunaPlanMix.FromHeader(plan.Header);
        Assert.True(mix.RangeMoves);
        Assert.True(mix.LockedAppends);

        Stopwatch real = Stopwatch.StartNew();
        KahunaPlanResult result = await KahunaPlanRunner.RunPlanAsync((int)plan.Seed, plan.Actions, mix, null, deadline.Token);
        Report(output, (int)plan.Seed, mix, result, real.Elapsed);

        Assert.True(result.Passed, $"The plan failed with {result.Signature}: {result.Error}");

        // The split point is the second list, which both transactions use.
        Assert.Contains(result.Journal, line => line.Contains("split kv at kv/list1 through node", StringComparison.Ordinal)
            && line.Contains(": Succeeded, partition 3,", StringComparison.Ordinal));

        // The two ranges have different leaders: one node that leads both keeps the lock in the same memory.
        Assert.Contains(result.Journal, line => line.Contains("transfer leader of partition 1 ", StringComparison.Ordinal)
            && (line.EndsWith("to node 1: Success", StringComparison.Ordinal) || line.EndsWith("to node 1: skipped, leader 1", StringComparison.Ordinal)));
        Assert.Contains(result.Journal, line => line.Contains("transfer leader of partition 3 ", StringComparison.Ordinal)
            && (line.EndsWith("to node 0: Success", StringComparison.Ordinal) || line.EndsWith("to node 0: skipped, leader 0", StringComparison.Ordinal)));

        // The second transaction is refused, and the first one commits: eight setup and final transactions, and it.
        Assert.Contains(result.Journal, line => line.Contains("write of kv/list1 in", StringComparison.Ordinal)
            && line.EndsWith("answered MustRetry", StringComparison.Ordinal));
        Assert.Contains("appends 10 (ok 9, fail 1, unknown 0)", result.Histories, StringComparison.Ordinal);
    }

    /// <summary>
    /// Each partition starts with a replica on each node. The plan sets a replication factor of 1 on partition 1 and of
    /// 2 on partition 2 while every workload runs, so the placement pass removes replicas from both, and then clears
    /// both factors, so it adds the replicas back. Each factor must reach the partition map: a run in which no replica
    /// moved would check nothing about the moves.
    /// </summary>
    [Fact]
    public async Task ReplicaMovesPlan_TrimsAndRestoresTheReplicasOfTwoPartitionsUnderTheWorkloads_AndEveryCheckPasses()
    {
        using CancellationTokenSource deadline = CancellationTokenSource.CreateLinkedTokenSource(TestContext.Current.CancellationToken);
        deadline.CancelAfter(TimeSpan.FromMinutes(6));

        PlanFile<KahunaActionKind> plan = PlanCorpus.Read<KahunaActionKind>(Path.Combine(CorpusDirectory, "replica-trims-and-restores-under-the-workloads.plan.txt"));
        KahunaPlanMix mix = KahunaPlanMix.FromHeader(plan.Header);
        Assert.True(mix.ReplicaMoves);
        Assert.False(mix.RangeMoves);

        Stopwatch real = Stopwatch.StartNew();
        KahunaPlanResult result = await KahunaPlanRunner.RunPlanAsync((int)plan.Seed, plan.Actions, mix, null, deadline.Token);
        Report(output, (int)plan.Seed, mix, result, real.Elapsed);

        foreach (string line in result.Journal.Where(line => line.Contains("replication factor", StringComparison.Ordinal)
            || line.Contains("replica sets", StringComparison.Ordinal)
            || line.Contains("replicas of slot", StringComparison.Ordinal)))
            output.WriteLine(line);

        Assert.True(result.Passed, $"The plan failed with {result.Signature}: {result.Error}");

        // Slot 0 picks partition 1 and slot 1 picks partition 2: the data partitions in id order.
        Assert.Contains(result.Journal, line => line.Contains("replication factor of partition 1 to 1 through node", StringComparison.Ordinal) && line.EndsWith(": Success", StringComparison.Ordinal));
        Assert.Contains(result.Journal, line => line.Contains("replication factor of partition 2 to 2 through node", StringComparison.Ordinal) && line.EndsWith(": Success", StringComparison.Ordinal));
        Assert.Contains(result.Journal, line => line.Contains("replication factor of partition 1 to 0 through node", StringComparison.Ordinal) && line.EndsWith(": Success", StringComparison.Ordinal));
        Assert.Contains(result.Journal, line => line.Contains("replication factor of partition 2 to 0 through node", StringComparison.Ordinal) && line.EndsWith(": Success", StringComparison.Ordinal));

        // The placement pass moved the replicas: partition 1 had one voter, and partition 2 had two at the same time.
        Assert.Contains(result.Journal, line => line.Contains("replica sets as node", StringComparison.Ordinal)
            && VotersOnly(line, 1) == 1
            && VotersOnly(line, 2) == 2);

        // The replicas of a partition in a "replica sets" journal line when each one is a voter, or -1.
        static int VotersOnly(string line, int partitionId)
        {
            string marker = $" p{partitionId} [";
            int start = line.IndexOf(marker, StringComparison.Ordinal);

            if (start < 0)
                return -1;

            start += marker.Length;
            int end = line.IndexOf(']', start);
            string[] replicas = line[start..end].Split(", ");

            return replicas.All(replica => replica.EndsWith(" Voter", StringComparison.Ordinal)) ? replicas.Length : -1;
        }
    }

    [Fact]
    public async Task BankWithTheSameWrongBalanceOnEveryReplica_FailsTheBankCheck_WithoutABankReadAction()
    {
        using CancellationTokenSource deadline = CancellationTokenSource.CreateLinkedTokenSource(TestContext.Current.CancellationToken);
        deadline.CancelAfter(TimeSpan.FromMinutes(6));

        // The plan has no bank read action. The final read of the run must see the balance that the test writes.
        ScenarioAction<KahunaActionKind>[] plan =
        [
            new(0, KahunaActionKind.Write, "n0", null, 0),
            new(1, KahunaActionKind.Steps, null, null, 8),
        ];

        KahunaPlanMix mix = KahunaPlanMix.Default with { Appends = false, Snapshots = false, Locks = false, Sequences = false, Accounts = 2 };

        Stopwatch real = Stopwatch.StartNew();
        KahunaPlanResult result = await KahunaPlanRunner.RunPlanAsync(7, plan, mix, null, deadline.Token,
            beforeFinalReads: async (cluster, client, ct) =>
            {
                // A committed write, so every replica holds the same wrong total.
                OpOutcome written = await cluster.DriveAsync(client.OverwriteAsync(0, client.Accounts[0], "0"), ct);
                Assert.Equal(OpOutcome.Ok, written);
            });

        Report(output, 7, mix, result, real.Elapsed);

        Assert.False(result.Passed);
        Assert.Equal("invariant:" + BankChecker.Name, result.Signature);
        Assert.Contains("saw a total of 100, not 200", result.Error?.Message);
    }

    [Theory]
    [InlineData(true, true)]
    [InlineData(true, false)]
    [InlineData(false, true)]
    public void Generator_WithNoNodeCallOrStorageFaults_StillDrawsClockSkewsAndSnapshotHolds(bool clockSkew, bool snapshots)
    {
        KahunaPlanMix mix = KahunaPlanMix.Default with { NodeFaults = false, CallFaults = false, StorageFaults = false, ClockSkew = clockSkew, Snapshots = snapshots };
        KahunaScenarioGenerator generator = new(new Kommander.Simulation.Random.SimulationRandom(123), 3, 3, mix);

        int skews = 0;
        int holds = 0;

        for (int i = 0; i < 10_000; i++)
        {
            ScenarioAction<KahunaActionKind> action = generator.Next(new KahunaObservation(0));
            skews += action.Kind == KahunaActionKind.SkewClock ? 1 : 0;
            holds += action.Kind == KahunaActionKind.HoldSnapshot ? 1 : 0;
        }

        output.WriteLine($"skews {skews}, holds {holds}");
        Assert.Equal(clockSkew, skews > 0);
        Assert.Equal(snapshots, holds > 0);
    }

    [Fact]
    public async Task ShrunkPlanOfAFailedSeed_ReadsBackAsACorpusPlanWithItsHeader()
    {
        // A fake oracle: a plan fails while it holds a crash of n1. The shrinker must remove every other action.
        ScenarioAction<KahunaActionKind>[] plan =
        [
            new(0, KahunaActionKind.Write, "n0", null, 1),
            new(1, KahunaActionKind.Read, "n2", null, 1),
            new(2, KahunaActionKind.Crash, "n1"),
            new(3, KahunaActionKind.Steps, null, null, 8),
            new(4, KahunaActionKind.Restart, "n1"),
            new(5, KahunaActionKind.Append, "n0", null, 2),
        ];

        const string signature = "invariant:replicas-agree";
        PlanShrinker<KahunaActionKind> shrinker = new(
            KahunaPlanVocabulary.Instance,
            (candidate, _) => Task.FromResult(new ShrinkAttempt(
                candidate.Any(action => action.Kind == KahunaActionKind.Crash && action.Target == "n1") ? signature : "none")),
            new ShrinkOptions<KahunaActionKind> { MaxCandidates = 40 });

        ShrinkResult<KahunaActionKind> shrunk = await shrinker.ShrinkAsync(plan, signature, TestContext.Current.CancellationToken);

        KahunaPlanMix mix = KahunaPlanMix.Default with { Locks = false };
        shrunk = shrunk with { Header = KahunaPlanRunner.Header(4242, mix).ToDictionary(pair => pair.Key, pair => pair.Value) };

        string directory = Path.Combine(Path.GetTempPath(), "kahuna-dst-" + Guid.NewGuid().ToString("N"));

        try
        {
            string path = shrunk.WriteArtifact(directory, "seed-4242");
            PlanFile<KahunaActionKind> read = PlanCorpus.Read<KahunaActionKind>(path);

            Assert.Equal(4242UL, read.Seed);
            Assert.Equal(KahunaActionKind.Crash, Assert.Single(read.Actions).Kind);
            Assert.False(KahunaPlanMix.FromHeader(read.Header).Locks);
            Assert.Single(PlanCorpus.Load<KahunaActionKind>(directory));
        }
        finally
        {
            Directory.Delete(directory, recursive: true);
        }
    }

    /// <summary>Writes the outcome of a run, the verdict of each checker and the history sizes to the test output.</summary>
    internal static void Report(ITestOutputHelper output, int seed, KahunaPlanMix mix, KahunaPlanResult result, TimeSpan real)
    {
        output.WriteLine(
            $"seed {seed}: {result.Signature} after {result.Actions.Count} actions, {result.Steps} steps, {real.TotalSeconds:F1} s real, " +
            $"{result.BusySettles} busy settles, {result.InconclusiveSettles} inconclusive");

        output.WriteLine("  mix: " + mix.Describe());
        output.WriteLine("  actions: " + string.Join(", ", result.Actions
            .GroupBy(action => action.Kind)
            .OrderBy(group => group.Key)
            .Select(group => $"{group.Key} {group.Count()}")));
        output.WriteLine("  histories: " + result.Histories);

        foreach (HistoryCheckResult check in result.Checks)
            output.WriteLine("  " + check);
    }

    /// <summary>Writes the plan of a run to <see cref="ArtifactDirectory"/> and answers its path.</summary>
    internal static string WritePlan(int seed, KahunaPlanMix mix, KahunaPlanResult result, string name)
    {
        Directory.CreateDirectory(ArtifactDirectory);

        string path = Path.GetFullPath(Path.Combine(ArtifactDirectory, $"{name}-seed-{seed}{PlanCorpus.FilePattern.TrimStart('*')}"));
        File.WriteAllText(path, ScenarioPlan.Format(KahunaPlanRunner.Header(seed, mix, result), result.Actions, KahunaPlanVocabulary.Instance));

        return path;
    }
}
