using Kommander.Simulation.Plans;

namespace Kahuna.Server.Tests.Simulation.Plans;

/// <summary>The answer of a watched run: its result, and the description of the stall when the watchdog cancelled it.</summary>
internal sealed record KahunaWatchedRun(KahunaPlanResult Result, string? Stalled);

/// <summary>
/// Runs one plan under a watchdog. Each step and each action of the run is progress (see <see cref="KahunaPlanProgress"/>).
/// <para>
/// At the start of each action the watchdog writes the plan of the run up to that action to the in-flight file. A run
/// with no progress for the stall time is cancelled, its in-flight file stays, and the answer names the stall and the
/// file. A run that returns without a stall deletes the file. A run that does not return in the grace time after the
/// cancel throws <see cref="TimeoutException"/>, and its in-flight file stays too.
/// </para>
/// </summary>
internal sealed class KahunaPlanWatchdog
{
    /// <summary>The real time with no step and no action after which a run is cancelled.</summary>
    public TimeSpan StallAfter { get; init; } = TimeSpan.FromMinutes(10);

    /// <summary>How often the watchdog reads the progress of the run.</summary>
    public TimeSpan WatchEvery { get; init; } = TimeSpan.FromSeconds(10);

    /// <summary>How long a cancelled run gets to return.</summary>
    public TimeSpan CancelGrace { get; init; } = TimeSpan.FromMinutes(2);

    /// <summary>The path of the in-flight plan of <paramref name="seed"/> in <paramref name="directory"/>.</summary>
    public static string InflightPath(string directory, int seed) =>
        Path.GetFullPath(Path.Combine(directory, $"inflight-seed-{seed}{PlanCorpus.FilePattern.TrimStart('*')}"));

    public async Task<KahunaWatchedRun> RunAsync(
        int seed,
        KahunaPlanMix mix,
        string directory,
        Func<KahunaPlanProgress, CancellationToken, Task<KahunaPlanResult>> run,
        CancellationToken cancellationToken)
    {
        Directory.CreateDirectory(directory);
        string inflight = InflightPath(directory, seed);

        KahunaPlanProgress progress = new();
        progress.ActionStarted += applied =>
            File.WriteAllText(inflight, ScenarioPlan.Format(KahunaPlanRunner.Header(seed, mix), applied, KahunaPlanVocabulary.Instance));

        using CancellationTokenSource stall = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken);
        Task<KahunaPlanResult> running = run(progress, stall.Token);
        string? stalled = null;

        while (!running.IsCompleted)
        {
            await Task.WhenAny(running, Task.Delay(WatchEvery, cancellationToken)).ConfigureAwait(false);

            if (running.IsCompleted || progress.SinceLastProgress < StallAfter)
                continue;

            stalled = $"seed {seed}: no step or action for {progress.SinceLastProgress.TotalSeconds:F0} s at step {progress.Step}, " +
                      $"after {progress.Applied.Count} actions; in-flight plan {inflight}";

            stall.Cancel();

            if (await Task.WhenAny(running, Task.Delay(CancelGrace, cancellationToken)).ConfigureAwait(false) != running)
                throw new TimeoutException(stalled + "; the run did not return after the cancel.");

            break;
        }

        KahunaPlanResult result;

        try
        {
            result = await running.ConfigureAwait(false);
        }
        catch (OperationCanceledException) when (stalled is not null)
        {
            // The run gave up on the cancel of the watchdog instead of answering a result.
            result = new KahunaPlanResult(progress.Applied, "stalled", null, [], [], progress.Step, 0, 0, "", "");
        }

        if (stalled is null)
            File.Delete(inflight);

        return new KahunaWatchedRun(result, stalled);
    }
}
