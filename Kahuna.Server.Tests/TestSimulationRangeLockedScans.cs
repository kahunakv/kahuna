using System.Globalization;
using System.Text;
using Kahuna.Server.KeyValues;
using Kahuna.Server.KeyValues.Ranges;
using Kahuna.Server.KeyValues.Transactions.Data;
using Kahuna.Server.Tests.Simulation;
using Kahuna.Server.Tests.Simulation.History;
using Kahuna.Shared.KeyValue;
using Kommander.Time;
using Microsoft.Extensions.Logging;

namespace Kahuna.Server.Tests;

/// <summary>
/// Optimistic transactions that scan a key space under a Shared range lock and insert a row with the number of rows that
/// they saw, while nodes crash, lose their network, lead with a wrong clock, and give their partitions away. The leases
/// are short, so some locks end before the commit. The transactions are serializable when each row holds another number
/// and the numbers have no gap. Their commit timestamps have the same order, because a snapshot read shows that order.
/// </summary>
public sealed class TestSimulationRangeLockedScans
{
    private const string OnePhaseGate = "kahuna.durable_tx.one_phase_gate";

    private const string StagedGate = "kahuna.durable_tx.staged_gate";

    private const string LapseRefusals = "kahuna.durable_tx.lapsed_lock_propose_refusals";

    private const int Steps = 1_600;

    private const int MaxSkewMilliseconds = 2_000;

    private const int CommitWaitMilliseconds = 150;

    private readonly ITestOutputHelper output;

    public TestSimulationRangeLockedScans(ITestOutputHelper output) => this.output = output;

    [Theory]
    [InlineData(301, false)]
    [InlineData(302, false)]
    [InlineData(303, true)]
    [InlineData(304, true)]
    public async Task CountedInserts_UnderFaults_AreSerializable_InTimestampOrder(int seed, bool twoPartitions)
    {
        using CancellationTokenSource deadline = CancellationTokenSource.CreateLinkedTokenSource(TestContext.Current.CancellationToken);
        deadline.CancelAfter(TimeSpan.FromMinutes(6));
        CancellationToken ct = deadline.Token;

        using ILoggerFactory loggerFactory = LoggerFactory.Create(builder => builder.AddXUnit(output).SetMinimumLevel(LogLevel.Critical));
        await using KahunaSimulationCluster cluster = await KahunaSimulationCluster.StartAsync(new KahunaSimulationOptions
        {
            Seed = seed,
            InitialPartitions = 3,
            LoggerFactory = loggerFactory,
            ConfigureNode = options => options.OnePhaseApplyTimeValidation = options.DurableStagedCommit = true
        }, ct);
        await cluster.SpreadLeadersAsync(ct);

        using MetricCapture onePhase = new("outcome", OnePhaseGate);
        using MetricCapture staged = new("verdict", StagedGate);
        using MetricCapture lapses = new("", LapseRefusals);

        string space = KeySpaceRegistry.ExtractKeySpace(TestSimulationCrashRecovery.PickKeysOnPartition(cluster, 1, 1)[0]);
        string? beside = twoPartitions ? TestSimulationCrashRecovery.PickKeysOnPartition(cluster, 2, 1)[0] : null;

        SimulationClient client = new(cluster);
        Random random = new(seed);
        int down = -1, isolated = -1, repairAt = 0;

        // Some commits wait between their checks and their proposal. A restarted node has a new finalizer, so each step sets
        // the wait again.
        int commits = 0;
        cluster.AddStepCheck((running, _) =>
        {
            foreach (KahunaSimulationNode node in running.Nodes)
            {
                if (node.Node is { } alive)
                    ((KahunaManager)alive.Kahuna).KeyValues.Coordinator.DurableFinalizerForTests.TestAfterReadSetValidationHook = token =>
                        Interlocked.Increment(ref commits) % 3 == 0 ? Task.Delay(TimeSpan.FromMilliseconds(CommitWaitMilliseconds), node.Clock.TimeProvider, token) : Task.CompletedTask;
            }

            return Task.CompletedTask;
        });

        for (int step = 0; step < Steps; step++)
        {
            if (step % 6 == 0 && client.OutstandingCount < 6)
            {
                int node = random.Next(3), lease = random.Next(75, 600), hold = random.Next(2) == 0 ? random.Next(25, 400) : 0;
                client.Start(() => client.CountAndInsertAsync(node, space, beside, lease, hold));
            }

            if (repairAt != 0 && step >= repairAt)
            {
                if (down >= 0)
                    await cluster.RestartAsync(down, ct);
                if (isolated >= 0)
                    cluster.Heal(isolated);

                down = isolated = -1;
                repairAt = 0;
            }

            if (step % 90 == 45 && repairAt == 0)
            {
                int target = random.Next(3);

                switch (random.Next(4))
                {
                    case 0:
                        cluster.Crash(down = target);
                        repairAt = step + random.Next(20, 80);
                        break;
                    case 1:
                        cluster.Isolate(isolated = target);
                        repairAt = step + random.Next(20, 80);
                        break;
                    case 2:
                        cluster.GetNode(target).Clock.WallClockOffsetMilliseconds = random.Next(-MaxSkewMilliseconds, MaxSkewMilliseconds);
                        break;
                    default:
                        int partition = random.Next(1, 3);
                        client.Start(() => client.TransferLeaderAsync(target, partition));
                        break;
                }
            }

            await cluster.StepAsync(ct);
        }

        if (down >= 0)
            await cluster.RestartAsync(down, ct);
        if (isolated >= 0)
            cluster.Heal(isolated);

        await client.DrainAsync(ct);
        await cluster.WaitForConvergenceAsync(1_600, ct);

        KeyValueGetByRangeResult rows = await cluster.RunAsync(token => cluster.GetNode(0).Node!.Kahuna.LocateAndGetByRange(
            HLCTimestamp.Zero, space, null, true, null, false, 1_000, HLCTimestamp.Zero, KeyValueDurability.Persistent, token), ct);
        Assert.Equal((KeyValueResponseType.Get, false), (rows.Type, rows.HasMore));

        int[] inTimestampOrder = [.. rows.Items.OrderBy(static row => row.Item2.LastModified)
            .Select(static row => int.Parse(Encoding.UTF8.GetString(row.Item2.Value!), CultureInfo.InvariantCulture))];
        int[] answered = [.. client.CountedInserts.Where(static insert => insert.Outcome == OpOutcome.Ok).Select(static insert => insert.Count)];
        int unknown = client.CountedInserts.Count(static insert => insert.Outcome == OpOutcome.Unknown);
        double entered = twoPartitions ? staged.Total(StagedGate, "entered") : onePhase.Total(OnePhaseGate, "entered");

        output.WriteLine($"seed {seed}: {client.CountedInserts.Count} transactions, {inTimestampOrder.Length} rows, {answered.Length} answered, {unknown} unknown, " +
            $"{entered} rounds, {lapses.Total(LapseRefusals, "")} refused for a lapsed lock");

        Assert.Equal(Enumerable.Range(0, inTimestampOrder.Length), inTimestampOrder);
        Assert.All(answered, count => Assert.InRange(count, 0, inTimestampOrder.Length - 1));
        Assert.Equal(answered.Length, answered.Distinct().Count());
        Assert.InRange(inTimestampOrder.Length, answered.Length, answered.Length + unknown);
        Assert.True(answered.Length >= 10 && entered >= 10, "the load has to commit in one round");
    }
}
