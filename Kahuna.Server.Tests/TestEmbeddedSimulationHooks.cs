using System.Diagnostics;
using Kahuna.Server.Time;
using Kahuna.Shared.KeyValue;
using Kommander;
using Kommander.Simulation.Time;

namespace Kahuna.Server.Tests;

/// <summary>
/// The simulation hooks of <see cref="EmbeddedKahunaOptions"/> on an in-memory <see cref="EmbeddedKahunaCluster"/>: every
/// member reads one virtual clock, the Raft and Kahuna timers are off, and each member has a fixed election seed.
/// While the virtual clock stands still no election starts, however often the test runs the leader check. When the
/// clock moves, the members elect their leaders and serve a transaction.
/// </summary>
[Trait("Category", "DSTSmoke")]
public sealed class TestEmbeddedSimulationHooks
{
    private const long StepMilliseconds = 25;

    private readonly ITestOutputHelper output;

    public TestEmbeddedSimulationHooks(ITestOutputHelper output) => this.output = output;

    [Fact]
    public async Task InMemoryCluster_FrozenVirtualTime_ElectsNoLeader_ThenElectsWhenTimeMoves()
    {
        CancellationToken ct = TestContext.Current.CancellationToken;

        VirtualTickSource clock = new();
        List<EmbeddedKahunaNode> members = [];

        EmbeddedKahunaOptions options = new()
        {
            InitialPartitions = 2,
            Storage = "memory",
            WalStorage = "memory",
            KeyValueWritePreciseWake = false,
            Simulation = new EmbeddedSimulationHooks
            {
                CreateClock = _ => new NodeClock(clock, new DateTimeOffset(2026, 1, 1, 0, 0, 0, TimeSpan.Zero)),
                EnableRaftInternalTimers = false,
                EnableKahunaInternalTimers = false,
                ElectionTimeoutSeed = 17,
                Seed = 17,
                InstallProcessFaultPolicy = false,
                NodeCreated = node =>
                {
                    lock (members)
                        members.Add(node);
                },
            },
        };

        Task<EmbeddedKahunaCluster> creation = EmbeddedKahunaCluster.CreateInMemoryAsync(3, options, cancellationToken: ct);
        EmbeddedKahunaCluster? cluster = null;

        try
        {
            // The clock stands still: run the leader check of every member for two seconds of real time.
            Stopwatch frozen = Stopwatch.StartNew();
            int checks = 0;

            while (frozen.Elapsed < TimeSpan.FromSeconds(2) && !creation.IsCompleted)
            {
                foreach (EmbeddedKahunaNode member in Members(members))
                    ((RaftManager)member.Raft).TimerService.TriggerCheckLeader();

                checks++;
                await Task.Delay(10, ct);
            }

            if (creation.IsFaulted)
                await creation;

            Assert.Equal(3, Members(members).Length);
            Assert.False(creation.IsCompleted, "The cluster finished its start while the virtual clock stood still.");

            EmbeddedKahunaNode[] started = Members(members);

            for (int index = 0; index < started.Length; index++)
            {
                for (int partitionId = 0; partitionId <= options.InitialPartitions; partitionId++)
                {
                    long term = started[index].Raft.WalAdapter.GetCurrentTerm(partitionId);
                    Assert.True(term == 0, $"Member {index} reached term {term} of partition {partitionId} with the clock frozen.");
                }
            }

            output.WriteLine($"{checks} leader checks per member with the clock frozen: no term started");

            // The clock moves: advance it, refresh the membership, run the leader checks and the due ticks.
            long simulated = 0;
            long nextUpdate = 0;
            Stopwatch moving = Stopwatch.StartNew();

            while (!creation.IsCompleted)
            {
                Assert.True(moving.Elapsed < TimeSpan.FromSeconds(90), $"The cluster did not start after {simulated} ms of simulated time.");

                clock.AdvanceBy(StepMilliseconds);
                simulated += StepMilliseconds;

                foreach (EmbeddedKahunaNode member in Members(members))
                {
                    RaftManager raft = (RaftManager)member.Raft;

                    if (simulated >= nextUpdate)
                        await raft.UpdateNodes();

                    raft.TimerService.TriggerCheckLeader();
                    member.Ticker.PostDue();
                }

                if (simulated >= nextUpdate)
                    nextUpdate = simulated + 250;

                await Task.Delay(2, ct);
            }

            cluster = await creation;
            output.WriteLine($"leaders elected after {simulated} ms of simulated time");

            for (int partitionId = 0; partitionId < cluster.PartitionCount; partitionId++)
                Assert.InRange(await cluster.GetLeaderIndexAsync(partitionId, ct), 0, 2);

            Task<KeyValueResponseType> commit = TestSimulationCluster.CommitWriteAsync(cluster.GetNode(0).Kahuna, "hooks/k", "v", ct);

            while (!commit.IsCompleted)
            {
                clock.AdvanceBy(StepMilliseconds);

                foreach (EmbeddedKahunaNode member in Members(members))
                {
                    ((RaftManager)member.Raft).TimerService.TriggerCheckLeader();
                    member.Ticker.PostDue();
                }

                await Task.Delay(2, ct);
            }

            Assert.Equal(KeyValueResponseType.Committed, await commit);
        }
        finally
        {
            if (cluster is null && creation.IsCompletedSuccessfully)
                cluster = await creation;

            if (cluster is not null)
            {
                // Disposal waits on node timers, so the clock keeps moving until it ends.
                ValueTask disposal = cluster.DisposeAsync();

                while (!disposal.IsCompleted)
                {
                    clock.AdvanceBy(StepMilliseconds);
                    await Task.Delay(2, CancellationToken.None);
                }

                await disposal;
            }
        }
    }

    private static EmbeddedKahunaNode[] Members(List<EmbeddedKahunaNode> members)
    {
        lock (members)
            return [.. members];
    }
}
