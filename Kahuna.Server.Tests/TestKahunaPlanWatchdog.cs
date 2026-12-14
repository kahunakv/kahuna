using Kahuna.Server.Tests.Simulation.Plans;
using Kommander.Simulation.Shrinking;
using Kommander.Simulation.Plans;

namespace Kahuna.Server.Tests;

/// <summary>
/// The watchdog of the seed search cancels a run with no progress and keeps its in-flight plan, and it lets a run that
/// keeps making progress go on for longer than the stall time.
/// </summary>
[Trait("Category", "DSTSmoke")]
public sealed class TestKahunaPlanWatchdog : IDisposable
{
    private readonly string directory = Path.Combine(Path.GetTempPath(), "kahuna_watchdog_" + Guid.NewGuid().ToString("N"));

    private static readonly KahunaPlanWatchdog Watchdog = new()
    {
        StallAfter = TimeSpan.FromMilliseconds(300),
        WatchEvery = TimeSpan.FromMilliseconds(20),
        CancelGrace = TimeSpan.FromSeconds(10),
    };

    public void Dispose()
    {
        if (Directory.Exists(directory))
            Directory.Delete(directory, recursive: true);
    }

    private static ScenarioAction<KahunaActionKind> Action(int index) => new(index, KahunaActionKind.Steps, Value: index + 1);

    private static KahunaPlanResult Passed(IReadOnlyList<ScenarioAction<KahunaActionKind>> actions) =>
        new(actions, FailureSignature.None, null, [], [], 0, 0, 0, "", "");

    [Fact]
    public async Task RunWithoutProgress_IsCancelled_AndItsInflightPlanStays()
    {
        CancellationToken ct = TestContext.Current.CancellationToken;

        KahunaWatchedRun watched = await Watchdog.RunAsync(7, KahunaPlanMix.Default, directory, async (progress, token) =>
        {
            progress.OnAction(Action(0));
            progress.OnStep(1);
            progress.OnAction(Action(1));

            // The run hangs until the watchdog cancels it.
            await Task.Delay(Timeout.InfiniteTimeSpan, token);
            return Passed(progress.Applied);
        }, ct);

        string inflight = KahunaPlanWatchdog.InflightPath(directory, 7);

        Assert.NotNull(watched.Stalled);
        Assert.Contains(inflight, watched.Stalled);
        Assert.Contains("after 2 actions", watched.Stalled);
        Assert.True(File.Exists(inflight));

        PlanFile<KahunaActionKind> plan = PlanCorpus.Read<KahunaActionKind>(inflight);
        Assert.Equal(7UL, plan.Seed);
        Assert.Equal(2, plan.Actions.Count);
    }

    [Fact]
    public async Task RunThatKeepsMakingProgress_RunsPastTheStallTime_AndItsInflightPlanIsDeleted()
    {
        CancellationToken ct = TestContext.Current.CancellationToken;

        KahunaWatchedRun watched = await Watchdog.RunAsync(8, KahunaPlanMix.Default, directory, async (progress, token) =>
        {
            progress.OnAction(Action(0));

            // Five times the stall time, with a step every 50 ms.
            for (int step = 1; step <= 30; step++)
            {
                await Task.Delay(50, token);
                progress.OnStep(step);
            }

            return Passed(progress.Applied);
        }, ct);

        Assert.Null(watched.Stalled);
        Assert.True(watched.Result.Passed);
        Assert.False(File.Exists(KahunaPlanWatchdog.InflightPath(directory, 8)));
    }
}
