using System.Diagnostics;
using System.Globalization;
using Kahuna.Server.Tests.Simulation.Plans;
using Kommander.Simulation.Plans;
using Kommander.Simulation.Shrinking;
using Microsoft.Extensions.Logging;

namespace Kahuna.Server.Tests;

/// <summary>
/// The seed search of the nightly job. Each seed generates a plan and runs it. A failed seed writes its plan and the
/// journal of the failed run, measures how often the plan fails again on replay, shrinks the plan, and writes the
/// shrunk plan beside it in <c>TestResults/dst</c>.
/// <para>
/// The search runs only when <c>KAHUNA_DST_SEEDS</c> names how many seeds to run. <c>KAHUNA_DST_FIRST_SEED</c> sets the
/// first seed (default 1) and <c>KAHUNA_DST_ACTIONS</c> the actions of each plan (default 80). With
/// <c>KAHUNA_DST_SWARM=1</c>, each seed also draws its mix (<see cref="KahunaPlanMix.Swarm"/>) in place of the default
/// mix of the seed (<see cref="KahunaPlanMix.ForSeed"/>), which has every workload and every fault on.
/// <c>KAHUNA_DST_STAGED</c> set to 1 or 0 turns the staged commits of every seed on or off.
/// <c>KAHUNA_DST_WAITING_TRANSFERS_ONLY=1</c> gives every seed the mix <see cref="KahunaPlanMix.WaitingTransfersOnly"/>,
/// and <c>KAHUNA_DST_WAITING_LOCKS_ONLY=1</c> the mix <see cref="KahunaPlanMix.WaitingLocksOnly"/>.
/// </para>
/// <para>
/// <c>KAHUNA_DST_STALL_MINUTES</c> sets how long a run can go without a step or an action before the search cancels
/// it (default 10). A cancelled run is a failed seed, and the search goes on with the next seed. While a seed runs,
/// its plan up to the action that started last is in <c>TestResults/dst/inflight-seed-N.plan.txt</c>. The search
/// deletes the file when the run returns without a stall, so a file that stays names the seed and the actions of a
/// run that stalled, failed with an exception or was killed with the job.
/// </para>
/// <para>
/// <c>KAHUNA_DST_KEEP_PLANS=1</c> also writes the plan and the journal of each seed that passes, as
/// <c>passed-seed-N.plan.txt</c> and <c>passed-seed-N.journal.txt</c>, so the path of a clean run can be read.
/// </para>
/// <para>
/// <c>KAHUNA_DST_PLAN</c> names one plan file, such as a plan or a shrunk plan of the nightly job, for
/// <see cref="ReplayPlanFile_Passes"/> to run with the journal and the error written to the test output.
/// <c>KAHUNA_DST_LOG</c> adds the logs of the nodes from that level up, such as <c>Warning</c>.
/// </para>
/// </summary>
[Trait("Category", "DSTRandom")]
public sealed class TestSimulationRandom
{
    private const int ReplayAttempts = 3;

    private readonly ITestOutputHelper output;

    public TestSimulationRandom(ITestOutputHelper output) => this.output = output;

    private static int Setting(string name, int fallback) =>
        int.TryParse(Environment.GetEnvironmentVariable(name), NumberStyles.Integer, CultureInfo.InvariantCulture, out int value) ? value : fallback;

    [Fact]
    public async Task SeedSearch_EveryGeneratedPlanPasses()
    {
        int seeds = Setting("KAHUNA_DST_SEEDS", 0);
        Assert.SkipWhen(seeds <= 0, "The seed search runs when KAHUNA_DST_SEEDS names how many seeds to run.");

        int firstSeed = Setting("KAHUNA_DST_FIRST_SEED", 1);
        int actions = Setting("KAHUNA_DST_ACTIONS", 80);
        bool swarm = Setting("KAHUNA_DST_SWARM", 0) == 1;
        bool keepPlans = Setting("KAHUNA_DST_KEEP_PLANS", 0) == 1;
        int staged = Setting("KAHUNA_DST_STAGED", -1);
        KahunaPlanMix? only = Setting("KAHUNA_DST_WAITING_LOCKS_ONLY", 0) == 1 ? KahunaPlanMix.WaitingLocksOnly
            : Setting("KAHUNA_DST_WAITING_TRANSFERS_ONLY", 0) == 1 ? KahunaPlanMix.WaitingTransfersOnly : null;
        List<string> failures = [];

        // The instruments are those of the process. The search is the only test of its run, so they show its work.
        using MetricCapture stagedGate = new("verdict", StagedGateInstrument);
        using MetricCapture stagedEnds = new("outcome", StagedDecisionsInstrument, StagedConclusionsInstrument);
        using MetricCapture stagedRefusals = new("reason", StagedRefusalsInstrument);
        using MetricCapture writeWaits = new("exit", WriteWaitExitsInstrument);
        using MetricCapture lockWaits = new("exit", LockWaitExitsInstrument);
        using MetricCapture intentChecks = new("result", IntentChecksInstrument);

        for (int seed = firstSeed; seed < firstSeed + seeds; seed++)
        {
            KahunaPlanMix mix = only ?? (swarm ? KahunaPlanMix.Swarm(seed) : KahunaPlanMix.ForSeed(seed));

            if (staged >= 0)
                mix = mix with { StagedCommits = staged == 1 };

            CancellationToken ct = TestContext.Current.CancellationToken;
            Stopwatch real = Stopwatch.StartNew();

            (KahunaPlanResult result, string? stalled) = await RunWatchedAsync(
                seed, mix, (progress, token) => KahunaPlanRunner.RunGeneratedAsync(seed, actions, mix, null, token, progress), ct);
            TestSimulationPlans.Report(output, seed, mix, result, real.Elapsed);

            if (stalled is not null)
            {
                failures.Add(stalled);
                continue;
            }

            if (result.Passed)
            {
                if (keepPlans)
                    output.WriteLine($"  kept: {WritePlanAndJournal(seed, mix, result, "passed").PlanPath}");

                continue;
            }

            // A replay can take another path, so the journal of this run can be the only record of the failure.
            (string planPath, string journalPath) = WritePlanAndJournal(seed, mix, result, "random");
            output.WriteLine($"  plan: {planPath}");
            output.WriteLine($"  error: {result.Error?.Message}");
            output.WriteLine($"  journal: {journalPath}");

            // A run is deterministic only at step boundaries, so a replay can take another path.
            int reproduced = 0;

            for (int attempt = 0; attempt < ReplayAttempts; attempt++)
            {
                (KahunaPlanResult replay, string? replayStalled) = await RunWatchedAsync(
                    seed, mix, (progress, token) => KahunaPlanRunner.RunPlanAsync(seed, result.Actions, mix, null, token, progress), ct);

                if (replayStalled is not null)
                    output.WriteLine("  replay " + replayStalled);
                else if (replay.Signature == result.Signature)
                    reproduced++;
            }

            output.WriteLine($"  replay: {reproduced} of {ReplayAttempts} replays failed with {result.Signature}");

            string shrunkPath = "not shrunk: no replay reproduced the failure";

            if (reproduced > 0)
            {
                int seedOfRun = seed;

                PlanShrinker<KahunaActionKind> shrinker = new(
                    KahunaPlanVocabulary.Instance,
                    async (candidate, token) =>
                    {
                        (KahunaPlanResult attempt, string? attemptStalled) = await RunWatchedAsync(
                            seedOfRun, mix, (progress, attemptToken) => KahunaPlanRunner.RunPlanAsync(seedOfRun, candidate, mix, null, attemptToken, progress), token);

                        // A stalled candidate does not reproduce the failure.
                        return attemptStalled is not null
                            ? new ShrinkAttempt("stalled", attemptStalled)
                            : new ShrinkAttempt(attempt.Signature, attempt.Error?.Message);
                    },
                    new ShrinkOptions<KahunaActionKind>
                    {
                        MaxCandidates = 40,
                        MaxDuration = TimeSpan.FromMinutes(15),
                        AttemptsPerCandidate = ReproductionRate.RequiredAttempts((double)reproduced / ReplayAttempts, ceiling: 4),
                    });

                ShrinkResult<KahunaActionKind> shrunk = await shrinker.ShrinkAsync(result.Actions, result.Signature, ct);
                // The shrink result writes the signature and the step count of its own run.
                shrunk = shrunk with { Header = KahunaPlanRunner.Header(seed, mix).ToDictionary(pair => pair.Key, pair => pair.Value) };

                shrunkPath = Path.GetFullPath(shrunk.WriteArtifact(TestSimulationPlans.ArtifactDirectory, $"random-seed-{seed}"));
                output.WriteLine($"  shrunk {shrunk.Original.Count} actions to {shrunk.Shrunk.Count}: {shrunkPath}");
            }

            failures.Add($"seed {seed}: {result.Signature} ({reproduced} of {ReplayAttempts} replays failed); plan {planPath}; shrunk {shrunkPath}");
        }

        output.WriteLine($"staged commits: gate: {stagedGate.Describe(StagedGateInstrument)}");
        output.WriteLine($"  decisions after the answer: {stagedEnds.Describe(StagedDecisionsInstrument)}");
        output.WriteLine($"  concluded from the participants: {stagedEnds.Describe(StagedConclusionsInstrument)}");
        output.WriteLine($"  prepares refused for good, on each replica: {stagedRefusals.Describe(StagedRefusalsInstrument)}");
        output.WriteLine($"waiting writes, by the end of the wait: {writeWaits.Describe(WriteWaitExitsInstrument)}");
        output.WriteLine($"waiting lock requests, by the end of the wait: {lockWaits.Describe(LockWaitExitsInstrument)}");
        output.WriteLine($"checks of the owner of a write intent: {intentChecks.Describe(IntentChecksInstrument)}");

        Assert.True(failures.Count == 0, "Failed seeds:\n" + string.Join('\n', failures));
    }

    private const string StagedGateInstrument = "kahuna.durable_tx.staged_gate";

    private const string StagedDecisionsInstrument = "kahuna.durable_tx.staged_decisions";

    private const string StagedConclusionsInstrument = "kahuna.durable_tx.staged_conclusions";

    private const string StagedRefusalsInstrument = "kahuna.durable_tx.staged_prepare_refusals";

    private const string WriteWaitExitsInstrument = "kahuna.kv.write_wait.exits";

    private const string LockWaitExitsInstrument = "kahuna.kv.lock_wait.exits";

    private const string IntentChecksInstrument = "kahuna.kv.orphaned_intent_checks";

    /// <summary>Writes the plan of a run and, beside it, its error, its calls, its histories and its journal.</summary>
    private static (string PlanPath, string JournalPath) WritePlanAndJournal(int seed, KahunaPlanMix mix, KahunaPlanResult result, string name)
    {
        string planPath = TestSimulationPlans.WritePlan(seed, mix, result, name);
        string journalPath = Path.ChangeExtension(Path.ChangeExtension(planPath, null), ".journal.txt");
        File.WriteAllLines(journalPath, [$"error: {result.Error}", "calls: " + result.Calls, "histories: " + result.Histories, .. result.Journal]);
        return (planPath, journalPath);
    }

    /// <summary>Runs one plan under the watchdog of the search, with the in-flight plan in the artifact directory.</summary>
    private static async Task<(KahunaPlanResult Result, string? Stalled)> RunWatchedAsync(
        int seed, KahunaPlanMix mix, Func<KahunaPlanProgress, CancellationToken, Task<KahunaPlanResult>> run, CancellationToken cancellationToken)
    {
        KahunaPlanWatchdog watchdog = new() { StallAfter = TimeSpan.FromMinutes(Setting("KAHUNA_DST_STALL_MINUTES", 10)) };
        KahunaWatchedRun watched = await watchdog.RunAsync(seed, mix, TestSimulationPlans.ArtifactDirectory, run, cancellationToken);
        return (watched.Result, watched.Stalled);
    }

    [Fact]
    public async Task ReplayPlanFile_Passes()
    {
        string? path = Environment.GetEnvironmentVariable("KAHUNA_DST_PLAN");
        Assert.SkipWhen(string.IsNullOrEmpty(path), "The replay runs when KAHUNA_DST_PLAN names a plan file.");

        PlanFile<KahunaActionKind> plan = PlanCorpus.Read<KahunaActionKind>(path);
        KahunaPlanMix mix = KahunaPlanMix.FromHeader(plan.Header);

        // KAHUNA_DST_LOG names the lowest log level of the nodes to write to the test output, such as Warning.
        using ILoggerFactory? loggerFactory = Enum.TryParse(Environment.GetEnvironmentVariable("KAHUNA_DST_LOG"), out LogLevel level)
            ? LoggerFactory.Create(builder => builder.AddXUnit(output).SetMinimumLevel(level))
            : null;

        Stopwatch real = Stopwatch.StartNew();
        KahunaPlanResult result = await KahunaPlanRunner.RunPlanAsync((int)plan.Seed, plan.Actions, mix, loggerFactory, TestContext.Current.CancellationToken);
        TestSimulationPlans.Report(output, (int)plan.Seed, mix, result, real.Elapsed);

        // The journal of a passed run shows where its steps went, such as a slow convergence.
        output.WriteLine("calls: " + result.Calls);

        if (!result.Passed)
            output.WriteLine("error: " + result.Error);

        foreach (string line in result.Journal)
        {
            if (!line.Contains("] tick ", StringComparison.Ordinal))
                output.WriteLine(line);
        }

        Assert.True(result.Passed, $"The plan failed with {result.Signature}: {result.Error?.Message}");
    }
}
