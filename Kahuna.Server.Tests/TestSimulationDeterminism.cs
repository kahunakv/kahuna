using System.Diagnostics;
using Kahuna.Server.Tests.Simulation;
using Kahuna.Shared.KeyValue;

namespace Kahuna.Server.Tests;

/// <summary>
/// Measures how often one scenario gives the same state at each step boundary. Kommander and Nixie run their own
/// threads in the simulation, so the order of work inside one step is not fixed. The harness settles every step, and
/// the state at the end of a step must still match across runs in at least 9 of 10 runs.
/// </summary>
[Trait("Category", "DSTSmoke")]
public sealed class TestSimulationDeterminism
{
    private const int Runs = 10;

    /// <summary>The step at which the measured part begins, after the warm-up.</summary>
    private const int MeasureFromStep = 100;

    private readonly ITestOutputHelper output;

    public TestSimulationDeterminism(ITestOutputHelper output) => this.output = output;

    [Fact]
    public async Task OneScenario_RunTenTimes_GivesTheSameStepStatesInNineRunsOrMore()
    {
        List<(IReadOnlyList<string> Fingerprints, int StartStep, TimeSpan Real)> runs = new(Runs);

        for (int run = 0; run < Runs; run++)
            runs.Add(await RunScenarioAsync(seed: 97));

        // The most common sequence of step states is the reference.
        IGrouping<string, (IReadOnlyList<string> Fingerprints, int StartStep, TimeSpan Real)> reference = runs
            .GroupBy(r => string.Join("\n--\n", r.Fingerprints), StringComparer.Ordinal)
            .OrderByDescending(group => group.Count())
            .First();

        IReadOnlyList<string> expected = reference.First().Fingerprints;
        int matches = reference.Count();

        for (int run = 0; run < Runs; run++)
        {
            IReadOnlyList<string> actual = runs[run].Fingerprints;
            int firstDifference = FirstDifference(expected, actual);

            output.WriteLine(
                $"run {run}: start step {runs[run].StartStep}, {actual.Count} steps, {runs[run].Real.TotalSeconds:F1} s real, " +
                (firstDifference < 0 ? "same as the reference" : $"differs at workload step {firstDifference}"));

            if (firstDifference >= 0)
            {
                output.WriteLine("  reference:\n" + Indent(firstDifference < expected.Count ? expected[firstDifference] : "(no step)"));
                output.WriteLine("  this run:\n" + Indent(firstDifference < actual.Count ? actual[firstDifference] : "(no step)"));
            }
        }

        output.WriteLine($"{matches} of {Runs} runs gave the same state at each step boundary");
        Assert.True(matches >= 9, $"Only {matches} of {Runs} runs gave the same state at each step boundary.");
    }

    /// <summary>
    /// Starts a cluster, then writes keys in sequence through each node with two steps between the writes, and answers
    /// the state after each step of the workload.
    /// <para>
    /// A warm-up commit through each node runs first, and the run then steps to <see cref="MeasureFromStep"/>. The
    /// first run of a code path in a process compiles it. The settle cannot see compile time, so without the warm-up
    /// the first run of the process takes more steps.
    /// </para>
    /// </summary>
    private static async Task<(IReadOnlyList<string> Fingerprints, int StartStep, TimeSpan Real)> RunScenarioAsync(int seed)
    {
        using CancellationTokenSource deadline = CancellationTokenSource.CreateLinkedTokenSource(TestContext.Current.CancellationToken);
        deadline.CancelAfter(TimeSpan.FromMinutes(2));
        CancellationToken ct = deadline.Token;

        Stopwatch real = Stopwatch.StartNew();

        await using KahunaSimulationCluster cluster = await KahunaSimulationCluster.StartAsync(new KahunaSimulationOptions { Seed = seed }, ct);

        int startStep = cluster.StepNumber;

        for (int node = 0; node < cluster.NodeCount; node++)
        {
            IKahuna warm = cluster.GetNode(node).Node!.Kahuna;
            string key = $"warm{node}/v";
            Assert.Equal(KeyValueResponseType.Committed, await cluster.RunAsync(token => TestSimulationCluster.CommitWriteAsync(warm, key, "w", token), ct));
        }

        Assert.True(cluster.StepNumber < MeasureFromStep, $"The warm-up ended at step {cluster.StepNumber}.");

        while (cluster.StepNumber < MeasureFromStep)
            await cluster.StepAsync(ct);

        cluster.RecordFingerprints = true;

        for (int i = 0; i < 12; i++)
        {
            IKahuna kahuna = cluster.GetNode(i % cluster.NodeCount).Node!.Kahuna;
            string key = $"det{i % 4}/v";
            string value = "v" + i;

            KeyValueResponseType committed = await cluster.RunAsync(token => TestSimulationCluster.CommitWriteAsync(kahuna, key, value, token), ct);
            Assert.Equal(KeyValueResponseType.Committed, committed);

            await cluster.RunStepsAsync(2, ct);
        }

        return ([.. cluster.Fingerprints], startStep, real.Elapsed);
    }

    private static int FirstDifference(IReadOnlyList<string> expected, IReadOnlyList<string> actual)
    {
        int common = Math.Min(expected.Count, actual.Count);

        for (int i = 0; i < common; i++)
        {
            if (!string.Equals(expected[i], actual[i], StringComparison.Ordinal))
                return i;
        }

        return expected.Count == actual.Count ? -1 : common;
    }

    private static string Indent(string text) => string.Join('\n', text.TrimEnd().Split('\n').Select(line => "    " + line));
}
