using System.Globalization;
using Kahuna.Server.KeyValues;
using Kahuna.Server.KeyValues.Ranges;
using Kahuna.Server.KeyValues.Transactions;
using Kahuna.Server.KeyValues.Transactions.Data;
using Kahuna.Server.Tests.Simulation.History;
using Kahuna.Shared.KeyValue;
using Kommander;
using Kommander.Time;
using Kommander.Simulation;
using Kommander.Simulation.Plans;
using Kommander.Simulation.Random;
using Kommander.Simulation.Shrinking;
using Microsoft.Extensions.Logging;

namespace Kahuna.Server.Tests.Simulation.Plans;

/// <summary>The result of one plan run.</summary>
internal sealed record KahunaPlanResult(
    IReadOnlyList<ScenarioAction<KahunaActionKind>> Actions,
    string Signature,
    Exception? Error,
    IReadOnlyList<string> Journal,
    IReadOnlyList<HistoryCheckResult> Checks,
    int Steps,
    long BusySettles,
    long InconclusiveSettles,
    string Histories,
    string Calls)
{
    public bool Passed => Signature == FailureSignature.None;
}

/// <summary>
/// How far a run has come, for a watchdog on another thread: the plan, the actions applied so far and the last step.
/// Every member is safe to read while the run goes on.
/// </summary>
internal sealed class KahunaPlanProgress
{
    private readonly Lock gate = new();

    private readonly List<ScenarioAction<KahunaActionKind>> applied = [];

    private long lastProgressTimestamp = System.Diagnostics.Stopwatch.GetTimestamp();

    private int step;

    /// <summary>The step of the cluster at the last progress.</summary>
    public int Step => Volatile.Read(ref step);

    /// <summary>Real time since the last progress: a step, an action, or the start of the run.</summary>
    public TimeSpan SinceLastProgress => System.Diagnostics.Stopwatch.GetElapsedTime(Interlocked.Read(ref lastProgressTimestamp));

    /// <summary>The actions that the run started, in order.</summary>
    public IReadOnlyList<ScenarioAction<KahunaActionKind>> Applied
    {
        get
        {
            lock (gate)
                return applied.ToArray();
        }
    }

    /// <summary>Called when the run starts an action.</summary>
    public event Action<IReadOnlyList<ScenarioAction<KahunaActionKind>>>? ActionStarted;

    internal void OnAction(ScenarioAction<KahunaActionKind> action)
    {
        ScenarioAction<KahunaActionKind>[] snapshot;

        lock (gate)
        {
            applied.Add(action);
            snapshot = applied.ToArray();
        }

        Touch();
        ActionStarted?.Invoke(snapshot);
    }

    internal void OnStep(int stepNumber)
    {
        Volatile.Write(ref step, stepNumber);
        Touch();
    }

    private void Touch() => Interlocked.Exchange(ref lastProgressTimestamp, System.Diagnostics.Stopwatch.GetTimestamp());
}

/// <summary>
/// Runs a plan against a fresh <see cref="KahunaSimulationCluster"/>, then checks the histories.
/// <para>
/// <b>Run.</b> Each workload action starts one client operation that runs while the harness steps. Each fault
/// action changes the cluster at once. After each action the runner steps once, and <see cref="KahunaActionKind.Steps"/>
/// steps more. After the last action the runner repairs every fault that is still open, steps until the cluster is
/// quiet, waits for every client operation, and waits until the cluster converges
/// (<see cref="KahunaSimulationCluster.WaitForConvergenceAsync"/>). Then it reads the final state: every register
/// and every list through every node, and the bank in one transaction. A key that gives no successful read in
/// <see cref="FinalReadRounds"/> rounds fails the run with <see cref="FinalObservation"/>, apart from a clean run.
/// </para>
/// <para>
/// <b>Checks.</b> The per-step invariants of the cluster run at every step. At the end, each checker reads the history
/// of its workload. A failed check throws <see cref="InvariantViolationException"/> named by the checker, so the
/// failure signature of a run names the rule that broke.
/// </para>
/// </summary>
internal static class KahunaPlanRunner
{
    public const string LockResource = "lock0/r";

    /// <summary>The most steps that the cluster gets to converge after the repairs.</summary>
    public const int ConvergenceSteps = 1_600;

    public const string SequenceName = "seq0/s";

    /// <summary>The key space that routes by key range, in a run with range moves.</summary>
    public const string RangedKeySpace = "kv";

    /// <summary>The simulated time between two placement passes of each node in a run with replica moves.</summary>
    public const long PlacementPassIntervalMilliseconds = 500;

    public const int LockLeaseMilliseconds = 2_000;

    /// <summary>The lease of a snapshot hold. A hold that a plan never releases lapses within the convergence wait.</summary>
    public const int SnapshotHoldLeaseMilliseconds = 20_000;

    /// <summary>The failure of a run whose final state could not be read, so no checker saw it.</summary>
    public const string FinalObservation = "final-observation";

    /// <summary>
    /// The rule that a transaction whose coordinator crashed at its decision barrier reaches one decision, the same on
    /// every node, and leaves no prepared intent.
    /// </summary>
    public const string CoordinatorCrashOutcome = "coordinator-crash-outcome";

    /// <summary>
    /// The rounds of final reads before a key without a successful read fails the run. The rounds cover 20 simulated
    /// seconds, which is longer than the lease of a staged write intent (15 s by default). A transaction whose node
    /// crashed between its staged writes and the claim of its commit leaves staged intents on other nodes, and their
    /// lease releases them. A shorter window fails a run in which every key is released as designed.
    /// </summary>
    public const int FinalReadRounds = 20;

    /// <summary>The steps between two rounds of final reads: one simulated second.</summary>
    public const int StepsBetweenFinalReadRounds = 40;

    /// <summary>Generates a plan from <paramref name="seed"/> and runs it while it draws.</summary>
    public static async Task<KahunaPlanResult> RunGeneratedAsync(
        int seed,
        int actionCount,
        KahunaPlanMix mix,
        ILoggerFactory? loggerFactory,
        CancellationToken cancellationToken,
        KahunaPlanProgress? progress = null)
    {
        KahunaSimulationOptions options = OptionsFor(seed, mix, loggerFactory);
        KahunaScenarioGenerator generator = new(new SimulationRandom((ulong)seed), options.NodeCount, options.InitialPartitions + 1, mix);

        List<ScenarioAction<KahunaActionKind>> drawn = new(actionCount + 8);

        return await RunAsync(options, mix, drawn, async (cluster, client, apply) =>
        {
            for (int i = 0; i < actionCount; i++)
            {
                ScenarioAction<KahunaActionKind> action = generator.Next(new KahunaObservation(client.OutstandingCount));
                drawn.Add(action);
                await apply(action).ConfigureAwait(false);
            }

            foreach (ScenarioAction<KahunaActionKind> heal in generator.HealAll())
            {
                drawn.Add(heal);
                await apply(heal).ConfigureAwait(false);
            }
        }, null, progress, cancellationToken).ConfigureAwait(false);
    }

    /// <summary>
    /// Runs a fixed plan. <paramref name="beforeFinalReads"/> runs after the cluster converged and before the final
    /// reads, so a test can change the state that the checkers see.
    /// </summary>
    public static Task<KahunaPlanResult> RunPlanAsync(
        int seed,
        IReadOnlyList<ScenarioAction<KahunaActionKind>> plan,
        KahunaPlanMix mix,
        ILoggerFactory? loggerFactory,
        CancellationToken cancellationToken,
        KahunaPlanProgress? progress = null,
        Func<KahunaSimulationCluster, SimulationClient, CancellationToken, Task>? beforeFinalReads = null)
    {
        KahunaSimulationOptions options = OptionsFor(seed, mix, loggerFactory);

        return RunAsync(options, mix, plan, async (_, _, apply) =>
        {
            foreach (ScenarioAction<KahunaActionKind> action in plan)
                await apply(action).ConfigureAwait(false);
        }, beforeFinalReads, progress, cancellationToken);
    }

    /// <summary>
    /// The cluster of a run. With range moves, the periodic split and merge checks of each node do nothing, so only the
    /// actions of the plan split and merge ranges, and a shrunk plan keeps the moves that its failure needs. With
    /// replica moves, each partition has a replica on each node, and the placement pass runs every half second of
    /// simulated time, so a replication factor that a plan sets moves replicas.
    /// </summary>
    private static KahunaSimulationOptions OptionsFor(int seed, KahunaPlanMix mix, ILoggerFactory? loggerFactory)
    {
        const int nodeCount = 3;

        return new KahunaSimulationOptions
        {
            Seed = seed,
            NodeCount = nodeCount,
            LoggerFactory = loggerFactory,
            PlacementPassIntervalMilliseconds = mix.ReplicaMoves ? PlacementPassIntervalMilliseconds : 0,
            ConfigureNode = mix.RangeMoves || mix.ReplicaMoves || mix.StagedCommits
                ? node =>
                {
                    if (mix.StagedCommits)
                    {
                        node.DurableStagedCommit = true;
                        node.OnePhaseApplyTimeValidation = true;
                    }

                    if (mix.RangeMoves)
                    {
                        node.RangeSplitThreshold = 0;
                        node.RangeSplitLoadThreshold = 0;
                        node.RangeMergeMinSize = 0;
                    }

                    if (mix.ReplicaMoves)
                    {
                        node.ReplicationFactor = nodeCount;
                        node.EnablePlacementRebalancer = true;
                    }
                }
                : null,
        };
    }

    /// <summary>The header lines of a plan artifact for a run.</summary>
    public static IEnumerable<KeyValuePair<string, string>> Header(int seed, KahunaPlanMix mix, KahunaPlanResult? result = null)
    {
        yield return new("seed", seed.ToString(CultureInfo.InvariantCulture));

        foreach (KeyValuePair<string, string> line in mix.ToHeader())
            yield return line;

        if (result is not null)
        {
            yield return new("signature", result.Signature);
            yield return new("steps", result.Steps.ToString(CultureInfo.InvariantCulture));
        }
    }

    private static async Task<KahunaPlanResult> RunAsync(
        KahunaSimulationOptions options,
        KahunaPlanMix mix,
        IReadOnlyList<ScenarioAction<KahunaActionKind>> actions,
        Func<KahunaSimulationCluster, SimulationClient, Func<ScenarioAction<KahunaActionKind>, Task>, Task> body,
        Func<KahunaSimulationCluster, SimulationClient, CancellationToken, Task>? beforeFinalReads,
        KahunaPlanProgress? progress,
        CancellationToken cancellationToken)
    {
        KahunaSimulationCluster? cluster = null;
        SimulationClient? client = null;
        List<HistoryCheckResult> checks = [];
        Exception? error = null;
        RunState state = new();

        try
        {
            cluster = await KahunaSimulationCluster.StartAsync(options, cancellationToken).ConfigureAwait(false);
            client = new(cluster, mix.RangeMoves ? SimulationKeys.Ranged(RangedKeySpace) : SimulationKeys.Hashed);
            cluster.AddStepCheck((running, stepNumber) =>
            {
                progress?.OnStep(stepNumber);

                if (mix.StagedCommits)
                    state.ConfirmStagedCommits(running);

                return state.CrashParkedCoordinatorsAsync(running);
            });

            if (mix.RangeMoves)
            {
                await RegisterRangedKeySpaceAsync(cluster, RangedKeySpace, cancellationToken).ConfigureAwait(false);

                string[] written = client.Keys.Written(
                    mix.Registers ? mix.Keys : 0, mix.Appends || mix.LockedAppends ? mix.Keys : 0, mix.Bank ? mix.Accounts : 0, mix.Snapshots);

                // With no key-value workload a split still moves the empty range.
                state.SplitPoints = written.Length > 0 ? written : [RangedKeySpace + "/m"];
            }

            if (mix.LockedAppends || mix.WaitingLocks)
                cluster.Invariants.HeldRangeLocks = client.HeldRangeLocks;

            if (mix.Bank)
                await client.SetUpBankAsync(mix.Accounts, 100, cancellationToken).ConfigureAwait(false);

            WaitingRequests waitingRequests = new();

            if (mix.WaitingTransfers || mix.WaitingLocks)
                cluster.AddStepCheck(waitingRequests.CountAsync);

            if (mix is { RangeMoves: true, StagedCommits: true })
                await SpreadRangedKeySpaceAsync(cluster, client, mix, cancellationToken).ConfigureAwait(false);

            if (mix.Sequences)
                await client.CreateSequenceAsync(SequenceName, cancellationToken).ConfigureAwait(false);

            SimulationClient started = client;
            await body(cluster, started, action =>
            {
                progress?.OnAction(action);
                return ApplyAsync(cluster, started, mix, state, action, cancellationToken);
            }).ConfigureAwait(false);

            await RepairAllAsync(cluster, started, state, cancellationToken).ConfigureAwait(false);
            await cluster.RunStepsAsync(40, cancellationToken).ConfigureAwait(false);
            await client.DrainAsync(cancellationToken).ConfigureAwait(false);

            // After the drain, so no trim of the plan that is still running sets a factor after this.
            if (mix.ReplicaMoves)
                await ClearReplicationFactorsAsync(cluster, cancellationToken).ConfigureAwait(false);

            // 40 s of simulated time: a transaction timeout, a decision deadline and a maintenance tick fit in it.
            await cluster.WaitForConvergenceAsync(ConvergenceSteps, cancellationToken).ConfigureAwait(false);
            state.CheckCrashedTransactions(cluster);

            if (mix.WaitingTransfers || mix.WaitingLocks)
                waitingRequests.CheckNoneLeft(cluster);

            if (beforeFinalReads is not null)
                await beforeFinalReads(cluster, started, cancellationToken).ConfigureAwait(false);

            await ReadFinalStateAsync(cluster, started, mix, cancellationToken).ConfigureAwait(false);

            if (mix.Registers)
                checks.Add(RegisterChecker.Check(client.Registers));

            if (mix.Appends || mix.LockedAppends)
                checks.Add(AppendChecker.Check(client.Appends));

            if (mix.Bank)
                checks.Add(BankChecker.Check(client.BankReads, client.Accounts, client.BankTotal));

            if (mix.Snapshots)
                checks.Add(SnapshotChecker.Check(client.SnapshotWrites, client.SnapshotReads));

            if (mix.Locks)
            {
                HistoryCheckResult locks = LockChecker.Check(client.Locks, state.MaxClockAheadMilliseconds);
                checks.Add(locks);

                // The lock calls in the order of their start, so a failed check can be read against the node logs.
                if (!locks.IsValid)
                {
                    cluster.Record($"largest clock offset ahead: {state.MaxClockAheadMilliseconds} ms");

                    foreach (LockOp op in client.Locks.OrderBy(op => op.InvokeOrder).ThenBy(op => op.Id))
                        cluster.Record(op.Describe());
                }
            }

            if (mix.Sequences)
                checks.Add(SequencerChecker.Check(client.Sequences));

            foreach (HistoryCheckResult check in checks)
            {
                if (!check.IsValid)
                    throw new InvariantViolationException(check.Checker, check.ToString(), cluster.StepNumber, null, null, null);
            }
        }
        catch (Exception ex) when (ex is not OperationCanceledException || !cancellationToken.IsCancellationRequested)
        {
            error = ex;
            cluster?.Record("state at the failure: " + cluster.DescribeState() + "\n" + cluster.Fingerprint() + DescribeLogs(cluster) + "storage files: " + cluster.DescribeStorageFiles());

            if (cluster is not null && client is not null && ex is InvariantViolationException { InvariantName: SimulationInvariants.ReplicasAgree })
                await RecordLocalReadsAsync(cluster, client.Accounts, cancellationToken).ConfigureAwait(false);
        }

        int steps = cluster?.StepNumber ?? 0;
        long busySettles = cluster?.BusySettles ?? 0;
        long inconclusiveSettles = cluster?.InconclusiveSettles ?? 0;
        string calls = cluster is null ? "" : DescribeCalls(cluster.CallGate.Journal);

        if (cluster is not null)
        {
            try
            {
                await cluster.DisposeAsync().ConfigureAwait(false);
            }
            catch (Exception ex) when (ex is not OperationCanceledException || !cancellationToken.IsCancellationRequested)
            {
                // The failure of the run, if any, stays the result; a failed disposal is the result only of a clean run.
                cluster.Record("disposal failed: " + ex);
                error ??= ex;
            }
        }

        IReadOnlyList<string> journal = cluster?.Journal ?? [];

        string histories = client is null ? "no client" : DescribeHistories(client);

        return new KahunaPlanResult(actions.ToArray(), FailureSignature.Of(error), error, journal, checks, steps, busySettles, inconclusiveSettles, histories, calls);
    }

    /// <summary>
    /// Reads the final state that the checkers judge: each register and each list through every node, and the bank in
    /// one transaction. A round reads what no earlier round read; the run steps between rounds. Throws
    /// <see cref="FinalObservation"/> when a key has no successful read after <see cref="FinalReadRounds"/> rounds, so
    /// a run whose final state nobody saw does not pass as clean.
    /// </summary>
    private static async Task ReadFinalStateAsync(KahunaSimulationCluster cluster, SimulationClient client, KahunaPlanMix mix, CancellationToken cancellationToken)
    {
        client.Label = "final read";

        HashSet<string> registers = mix.Registers ? Enumerable.Range(0, mix.Keys).Select(client.Keys.Register).ToHashSet(StringComparer.Ordinal) : [];
        HashSet<string> lists = mix.Appends || mix.LockedAppends ? Enumerable.Range(0, mix.Keys).Select(client.Keys.List).ToHashSet(StringComparer.Ordinal) : [];
        bool bank = mix.Bank && client.Accounts.Count > 0;

        for (int round = 0; round < FinalReadRounds && (registers.Count > 0 || lists.Count > 0 || bank); round++)
        {
            if (round > 0)
                await cluster.RunStepsAsync(StepsBetweenFinalReadRounds, cancellationToken).ConfigureAwait(false);

            List<(HashSet<string> Pending, string Key, Task<bool> Read)> reads = [];

            for (int node = 0; node < cluster.NodeCount; node++)
            {
                int reader = node;

                foreach (string key in registers)
                    reads.Add((registers, key, Task.Run(() => client.RegisterReadAsync(reader, key), cancellationToken)));

                foreach (string key in lists)
                    reads.Add((lists, key, Task.Run(() => client.FinalListReadAsync(reader, key), cancellationToken)));
            }

            Task<bool>? bankRead = bank ? Task.Run(() => client.BankReadAsync(round % cluster.NodeCount), cancellationToken) : null;

            List<Task> all = [.. reads.Select(r => (Task)r.Read)];
            if (bankRead is not null)
                all.Add(bankRead);

            await cluster.DriveAsync(Task.WhenAll(all), cancellationToken).ConfigureAwait(false);

            foreach ((HashSet<string> pending, string key, Task<bool> read) in reads)
            {
                if (read.Result)
                    pending.Remove(key);
            }

            if (bankRead is not null && bankRead.Result)
                bank = false;
        }

        List<string> missing = [.. registers.Order(StringComparer.Ordinal), .. lists.Order(StringComparer.Ordinal)];

        if (bank)
            missing.Add("the bank accounts");

        if (missing.Count > 0)
            throw new InvariantViolationException(
                FinalObservation,
                $"no successful final read of {string.Join(", ", missing)} in {FinalReadRounds} rounds",
                cluster.StepNumber, null, null, null);
    }

    /// <summary>
    /// Reads each key through the local actor of each node, without a route to the leader, and writes the answers to
    /// the journal: the memory of a node can hold a row that its store does not.
    /// </summary>
    private static async Task RecordLocalReadsAsync(KahunaSimulationCluster cluster, IReadOnlyList<string> keys, CancellationToken cancellationToken)
    {
        foreach (KahunaSimulationNode node in cluster.Nodes)
        {
            if (!node.IsRunning)
                continue;

            KahunaManager manager = (KahunaManager)node.Node!.Kahuna;

            foreach (string key in keys)
            {
                try
                {
                    (KeyValueResponseType type, ReadOnlyKeyValueEntry? entry) = await cluster.RunAsync(
                        _ => manager.KeyValues.TryGetValue(HLCTimestamp.Zero, key, -1, HLCTimestamp.Zero, KeyValueDurability.Persistent),
                        cancellationToken).ConfigureAwait(false);

                    string value = entry?.Value is null ? "null" : System.Text.Encoding.UTF8.GetString(entry.Value);
                    cluster.Record($"local read node {node.Index} {key}: {type} rev {entry?.Revision} '{value}'");
                }
                catch (Exception ex) when (ex is not OperationCanceledException || !cancellationToken.IsCancellationRequested)
                {
                    cluster.Record($"local read node {node.Index} {key}: {ex.GetType().Name}");
                }
            }
        }
    }

    /// <summary>The log entries of each partition on each node, as index, term, type and checkpoint mark.</summary>
    private static string DescribeLogs(KahunaSimulationCluster cluster)
    {
        System.Text.StringBuilder text = new();

        foreach (KahunaSimulationNode node in cluster.Nodes)
        {
            foreach (int partitionId in cluster.SeenPartitionIds())
            {
                text.Append("node ").Append(node.Index).Append(" p").Append(partitionId)
                    .Append(" floor=").Append(node.Wal.GetCompactionFloor(partitionId))
                    .Append(" checkpoint=").Append(node.Wal.GetLastCheckpoint(partitionId)).Append(':');

                foreach (Kommander.Data.RaftLog log in node.Wal.ReadLogs(partitionId))
                    text.Append(' ').Append(log.Id).Append('/').Append(log.Term).Append('/').Append(log.LogType).Append('/').Append(log.Type);

                text.AppendLine();
            }
        }

        return text.ToString();
    }

    /// <summary>The inter-node calls of a run: how many each sender made of each operation.</summary>
    private static string DescribeCalls(IReadOnlyList<CallGateEvent> events) =>
        string.Join("; ", events
            .Where(e => e.Action == "admitted")
            .GroupBy(e => (e.From, e.Operation))
            .OrderBy(group => group.Key.From, StringComparer.Ordinal)
            .ThenBy(group => group.Key.Operation, StringComparer.Ordinal)
            .Select(group => $"{group.Key.From} {group.Key.Operation} {group.Count()}"));

    /// <summary>The size of each history and how many of its operations took effect, failed or stayed unknown.</summary>
    private static string DescribeHistories(SimulationClient client)
    {
        static string Count<T>(string name, IReadOnlyCollection<T> ops, Func<T, OpOutcome> outcome) =>
            $"{name} {ops.Count} (ok {ops.Count(op => outcome(op) == OpOutcome.Ok)}, fail {ops.Count(op => outcome(op) == OpOutcome.Fail)}, unknown {ops.Count(op => outcome(op) == OpOutcome.Unknown)})";

        return string.Join("; ",
            Count("registers", client.Registers, op => op.Outcome),
            Count("appends", client.Appends, op => op.Outcome),
            Count("bank reads", client.BankReads, op => op.Outcome),
            Count("transfers", client.Transfers, op => op.Outcome),
            Count("snapshot writes", client.SnapshotWrites, op => op.Outcome),
            Count("snapshot reads", client.SnapshotReads, op => op.Outcome),
            Count("locks", client.Locks, op => op.Outcome),
            Count("sequences", client.Sequences, op => op.Outcome),
            Moves(MoveKind.Split, "splits"),
            Moves(MoveKind.Merge, "merge passes"),
            Moves(MoveKind.TrimReplicas, "replica trims"),
            Moves(MoveKind.RestoreReplicas, "replica restores"));

        string Moves(MoveKind kind, string name)
        {
            List<ClusterMove> moves = client.Moves.Where(move => move.Kind == kind).ToList();

            string answers = string.Join(", ", moves
                .GroupBy(move => move.Answer, StringComparer.Ordinal)
                .OrderBy(group => group.Key, StringComparer.Ordinal)
                .Select(group => $"{group.Key} {group.Count()}"));

            return $"{name} {moves.Count} (took effect {moves.Count(move => move.TookEffect)}{(answers.Length > 0 ? "; " + answers : "")})";
        }
    }

    /// <summary>
    /// Clears every replication factor that is left on a data partition, through the node that leads the meta
    /// partition, and steps until its map holds none. The placement pass then adds the replicas back before the
    /// cluster can converge.
    /// </summary>
    private static async Task ClearReplicationFactorsAsync(KahunaSimulationCluster cluster, CancellationToken cancellationToken)
    {
        const int attempts = 20;

        for (int attempt = 0; attempt < attempts; attempt++)
        {
            int leader = await cluster.GetLeaderIndexAsync(RangeMapStore.MetaPartitionId).ConfigureAwait(false);
            RaftManager? raft = leader < 0 ? null : cluster.GetNode(leader).Raft;

            if (raft is not null)
            {
                List<int> overridden = [];

                foreach (Kommander.System.RaftPartitionRange range in raft.GetPartitionMap())
                {
                    if (range.PartitionId != RangeMapStore.MetaPartitionId
                        && range.State == Kommander.System.RaftPartitionState.Active
                        && range.ReplicationFactor != 0)
                        overridden.Add(range.PartitionId);
                }

                if (overridden.Count == 0)
                    return;

                foreach (int partitionId in overridden)
                {
                    string described = $"clear the replication factor of partition {partitionId} through node {leader}";

                    try
                    {
                        Kommander.Data.RaftPartitionLifecycleResult answer = await cluster.RunAsync(
                            token => raft.SetReplicationFactorAsync(partitionId, 0, token), cancellationToken).ConfigureAwait(false);

                        cluster.Record($"{described}: {answer.Status}");
                    }
                    catch (RaftException ex)
                    {
                        // The node lost the leadership of the meta partition; the next attempt asks the new leader.
                        cluster.Record($"{described}: {ex.Message}");
                        break;
                    }
                }
            }

            await cluster.RunStepsAsync(4, cancellationToken).ConfigureAwait(false);
        }

        throw new InvalidOperationException($"A replication factor is still set on a data partition after {attempts} attempts to clear it.");
    }

    /// <summary>
    /// Starts three transfers that meet, each through another node. Two of them move money between the same accounts in
    /// opposite directions, so each can hold the account that the other one waits for. The third one starts from the
    /// account of the first. The first two hold their first account for some simulated time, so the others wait in that
    /// time. The mix says whether they write or lock with a wait, or every second one of them each.
    /// </summary>
    private static void StartWaitingTransfers(
        KahunaSimulationCluster cluster, SimulationClient client, KahunaPlanMix mix, int target, int from, int to)
    {
        int accounts = client.Accounts.Count;
        int nodes = cluster.NodeCount;

        StartOne(0, from, to, 200);
        StartOne(1, to, from, 100);
        StartOne(2, from, (to + 1) % accounts, 0);

        void StartOne(int index, int payer, int payee, int hold)
        {
            int through = (target + index) % nodes;

            if (mix.WaitingLocks && (!mix.WaitingTransfers || (from + index) % 2 == 0))
                client.Start(() => client.LockingTransferAsync(through, payer, payee, 10, hold));
            else
                client.Start(() => client.WaitingTransferAsync(through, payer, payee, 10, hold));
        }
    }

    /// <summary>
    /// Seeds <paramref name="keySpace"/> as a key space that routes by key range, through node 0, and steps until every
    /// node routes it by key range. The workloads write to it only after that, so no node ever writes one of its keys
    /// by hash.
    /// </summary>
    internal static async Task RegisterRangedKeySpaceAsync(KahunaSimulationCluster cluster, string keySpace, CancellationToken cancellationToken)
    {
        for (int attempt = 0; attempt < 20; attempt++)
        {
            try
            {
                bool seeded = await cluster.RunAsync(
                    token => cluster.GetNode(0).Node!.Kahuna.RegisterKeyRangeAsync(keySpace, token), cancellationToken).ConfigureAwait(false);

                cluster.Record($"register key range {keySpace}: seeded {seeded}");
            }
            catch (Exception ex) when (ex is not OperationCanceledException || !cancellationToken.IsCancellationRequested)
            {
                cluster.Record($"register key range {keySpace}: {ex.GetType().Name}: {ex.Message}");
            }

            if (EveryNodeRoutesByRange(cluster, keySpace))
                return;

            await cluster.RunStepsAsync(4, cancellationToken).ConfigureAwait(false);
        }

        throw new InvalidOperationException($"Not every node routes key space '{keySpace}' by key range after 20 attempts. {cluster.DescribeState()}");
    }

    /// <summary>
    /// Splits the one range of the new key space in three, and steps until every node routes by them. A key space starts
    /// in one range, so a transaction has one participant until a split takes effect, and a plan has few splits. The
    /// bounds are in the accounts and in the lists, so transfers and list appends have several participants from the
    /// first one. A split needs keys on both sides, so the lists are written first, empty. A key space without the keys
    /// of a workload keeps fewer ranges.
    /// </summary>
    private static async Task SpreadRangedKeySpaceAsync(KahunaSimulationCluster cluster, SimulationClient client, KahunaPlanMix mix, CancellationToken cancellationToken)
    {
        List<string> bounds = [];

        // Each bound is between two keys of the workload.
        if (mix.Bank && mix.Accounts > 3)
            bounds.Add(client.Keys.Account(mix.Accounts / 2 - 1) + "~");

        if ((mix.Appends || mix.LockedAppends) && mix.Keys > 2)
        {
            await client.SetUpListsAsync(mix.Keys, cancellationToken).ConfigureAwait(false);
            bounds.Add(client.Keys.List(mix.Keys / 2 - 1) + "~");
        }

        for (int i = 0; i < bounds.Count; i++)
        {
            int ranges = i + 2;

            for (int attempt = 0; !cluster.Nodes.All(node => ((KahunaManager)node.Node!.Kahuna).KeyValues.RangeMapStore.Current.FindAll(RangedKeySpace).Count == ranges); attempt++)
            {
                if (attempt == 20)
                    throw new InvalidOperationException($"Not every node has {ranges} ranges of key space '{RangedKeySpace}' after {attempt} attempts. {cluster.DescribeState()}");

                await cluster.DriveAsync(client.SplitRangeAsync(RangedKeySpace, bounds[i]), cancellationToken).ConfigureAwait(false);
                await cluster.RunStepsAsync(4, cancellationToken).ConfigureAwait(false);
            }
        }
    }

    private static bool EveryNodeRoutesByRange(KahunaSimulationCluster cluster, string keySpace)
    {
        foreach (KahunaSimulationNode node in cluster.Nodes)
        {
            KeyValuesManager keyValues = ((KahunaManager)node.Node!.Kahuna).KeyValues;

            if (keyValues.KeySpaceRegistry.GetMode(keySpace) != RoutingMode.KeyRange || keyValues.RangeMapStore.Current.FindAll(keySpace).Count == 0)
                return false;
        }

        return true;
    }

    private static async Task ApplyAsync(
        KahunaSimulationCluster cluster,
        SimulationClient client,
        KahunaPlanMix mix,
        RunState state,
        ScenarioAction<KahunaActionKind> action,
        CancellationToken cancellationToken)
    {
        string described = action.Describe(KahunaPlanVocabulary.Instance);
        cluster.Record("action " + described);
        client.Label = described;

        int target = action.Target is null ? 0 : KahunaPlanVocabulary.NodeIndex(action.Target);
        int secondary = action.Secondary is null ? -1 : KahunaPlanVocabulary.NodeIndex(action.Secondary);
        KahunaSimulationNode node = cluster.GetNode(target);
        int value = (int)action.Value;

        switch (action.Kind)
        {
            case KahunaActionKind.Idle:
                break;

            case KahunaActionKind.Steps:
                await cluster.RunStepsAsync(Math.Max(0, value - 1), cancellationToken).ConfigureAwait(false);
                break;

            case KahunaActionKind.Write:
                {
                    string written = client.NextValue().ToString(CultureInfo.InvariantCulture);
                    client.Start(() => client.RegisterWriteAsync(target, client.Keys.Register(value), written));
                    break;
                }

            case KahunaActionKind.Read:
                client.Start(() => client.RegisterReadAsync(target, client.Keys.Register(value)));
                break;

            case KahunaActionKind.Append:
                {
                    // With staged commits the transaction also appends to a third list. It reads the list after its first
                    // one, so two appends can each read what the other one writes and write no list in common.
                    string? third = mix.StagedCommits && mix.Keys > 2 ? client.Keys.List((value + 2) % mix.Keys) : null;
                    client.Start(() => client.AppendAsync(target, client.Keys.List((value + 1) % Math.Max(1, mix.Keys)), client.Keys.List(value), third));
                }
                break;

            case KahunaActionKind.LockedAppend:
                {
                    int list = KahunaPlanVocabulary.LockedAppendList(action.Value) % Math.Max(1, mix.Keys);
                    int hold = KahunaPlanVocabulary.LockedAppendHoldMilliseconds(action.Value);
                    client.Start(() => client.LockedAppendAsync(target, client.Keys.List((list + 1) % Math.Max(1, mix.Keys)), client.Keys.List(list), hold));
                    break;
                }

            case KahunaActionKind.Transfer:
                if (client.Accounts.Count > 0)
                {
                    int from = (value / 16) % client.Accounts.Count;
                    int to = (value % 16) % client.Accounts.Count;

                    if (!mix.WaitingTransfers && !mix.WaitingLocks)
                        client.Start(() => client.TransferAsync(target, from, to, 10, secondary >= 0 ? secondary : null));
                    else
                        StartWaitingTransfers(cluster, client, mix, target, from, to);
                }

                break;

            case KahunaActionKind.BankRead:
                if (client.Accounts.Count > 0)
                    client.Start(() => client.BankReadAsync(target, mix.WaitingTransfers || mix.WaitingLocks ? 200 : 0, mix.WaitingLocks));
                break;

            case KahunaActionKind.SnapshotWrite:
                client.Start(() => client.SnapshotWriteAsync(target));
                break;

            case KahunaActionKind.SnapshotRead:
                client.Start(() => client.SnapshotReadAsync(target));
                break;

            case KahunaActionKind.PinnedRead:
                client.Start(() => client.PinnedSnapshotReadAsync(target));
                break;

            case KahunaActionKind.ReserveRange:
                client.Start(() => client.ReserveSequenceRangeAsync(target, SequenceName, Math.Max(1, value)));
                break;

            case KahunaActionKind.Acquire:
                client.Start(() => client.AcquireLockAsync(target, LockResource, "o" + value.ToString(CultureInfo.InvariantCulture), LockLeaseMilliseconds));
                break;

            case KahunaActionKind.Release:
                client.Start(() => client.ReleaseLockAsync(target, LockResource, "o" + value.ToString(CultureInfo.InvariantCulture)));
                break;

            case KahunaActionKind.NextValue:
                client.Start(() => client.NextSequenceValueAsync(target, SequenceName));
                break;

            case KahunaActionKind.Crash:
                if (node.IsRunning)
                    cluster.Crash(target);
                break;

            case KahunaActionKind.Restart:
                if (!node.IsRunning)
                    await cluster.RestartAsync(target, cancellationToken).ConfigureAwait(false);
                else
                    state.Disarm(cluster, target);
                break;

            case KahunaActionKind.Pause:
                cluster.Pause(target);
                break;

            case KahunaActionKind.Resume:
                cluster.Resume(target);
                break;

            case KahunaActionKind.Isolate:
                cluster.Isolate(target);
                break;

            case KahunaActionKind.Heal:
                cluster.Heal(target);
                break;

            case KahunaActionKind.BlockLink:
                cluster.RaftTransport.BlockLink(node.Endpoint, cluster.GetNode(secondary).Endpoint);
                cluster.InterNode.BlockDirection(node.Endpoint, cluster.GetNode(secondary).Endpoint);
                break;

            case KahunaActionKind.UnblockLink:
                cluster.RaftTransport.UnblockLink(node.Endpoint, cluster.GetNode(secondary).Endpoint);
                cluster.InterNode.UnblockDirection(node.Endpoint, cluster.GetNode(secondary).Endpoint);
                break;

            case KahunaActionKind.LoseReplies:
                cluster.CallGate.AddRule(CallFault.LoseReply, node.Endpoint, cluster.GetNode(secondary).Endpoint, count: value);
                break;

            case KahunaActionKind.DuplicateRequests:
                cluster.CallGate.AddRule(CallFault.Duplicate, node.Endpoint, cluster.GetNode(secondary).Endpoint, count: value);
                break;

            case KahunaActionKind.SlowDisk:
                node.Storage.WriteLatencyMilliseconds = value;
                break;

            case KahunaActionKind.FastDisk:
                node.Storage.WriteLatencyMilliseconds = 0;
                break;

            case KahunaActionKind.FailDiskWrites:
                node.Storage.FailNextWrites(value);
                break;

            case KahunaActionKind.DiskFull:
                node.Storage.SetOutOfSpace(true);
                break;

            case KahunaActionKind.DiskFree:
                node.Storage.SetOutOfSpace(false);
                break;

            case KahunaActionKind.SlowWal:
                node.Wal.WriteLatencyMilliseconds = value;
                break;

            case KahunaActionKind.FastWal:
                node.Wal.WriteLatencyMilliseconds = 0;
                break;

            case KahunaActionKind.SkewClock:
                node.Clock.WallClockOffsetMilliseconds = action.Value;
                state.MaxClockAheadMilliseconds = Math.Max(state.MaxClockAheadMilliseconds, action.Value);
                break;

            case KahunaActionKind.UnskewClock:
                node.Clock.WallClockOffsetMilliseconds = 0;
                break;

            case KahunaActionKind.TransferLeader:
                client.Start(() => client.TransferLeaderAsync(target, value));
                break;

            case KahunaActionKind.HoldSnapshot:
                if (!state.Holds.ContainsKey(target))
                {
                    Task<string?> hold = Task.Run(() => client.AcquireSnapshotHoldAsync(target, SnapshotHoldLeaseMilliseconds));
                    state.Holds[target] = hold;
                    client.Start(() => hold);
                }
                break;

            case KahunaActionKind.ReleaseSnapshot:
                if (state.Holds.Remove(target, out Task<string?>? held))
                    client.Start(() => client.ReleaseSnapshotHoldAsync(target, held));
                break;

            case KahunaActionKind.CrashCoordinator:
                if (node.IsRunning)
                    state.ArmCoordinatorCrash(cluster, target, CoordinatorCrashStage.DecisionBarrier);
                break;

            case KahunaActionKind.CrashAfterClaim:
                if (node.IsRunning)
                    state.ArmCoordinatorCrash(cluster, target, CoordinatorCrashStage.AfterClaim);
                break;

            case KahunaActionKind.CrashInsideRound:
                if (node.IsRunning)
                    state.ArmCoordinatorCrash(cluster, target, CoordinatorCrashStage.InsideRound, value);
                break;

            case KahunaActionKind.CutAfterClaim:
                if (node.IsRunning)
                    state.ArmCutAfterClaim(cluster, target, secondary);
                break;

            case KahunaActionKind.SplitRange:
                if (client.Keys.KeySpace is { } splitSpace && state.SplitPoints.Length > 0)
                {
                    string splitKey = state.SplitPoints[value % state.SplitPoints.Length];
                    client.Start(() => client.SplitRangeAsync(splitSpace, splitKey));
                }
                break;

            case KahunaActionKind.MergeRanges:
                if (client.Keys.KeySpace is not null)
                    client.Start(client.MergeRangesAsync);
                break;

            case KahunaActionKind.TrimReplicas:
                if (mix.ReplicaMoves)
                {
                    int slot = KahunaPlanVocabulary.TrimSlot(action.Value);
                    int replicationFactor = KahunaPlanVocabulary.TrimReplicationFactor(action.Value);
                    client.Start(() => client.TrimReplicasAsync(slot, replicationFactor));
                }
                break;

            case KahunaActionKind.RestoreReplicas:
                if (mix.ReplicaMoves)
                {
                    int slot = (int)(Math.Max(0, action.Value) % KahunaPlanVocabulary.ReplicaSlots);
                    client.Start(() => client.RestoreReplicasAsync(slot));
                }
                break;

            default:
                throw new ArgumentOutOfRangeException(nameof(action), action.Kind, "Unknown action.");
        }

        await cluster.StepAsync(cancellationToken).ConfigureAwait(false);
    }

    /// <summary>Repairs every fault that is still open, so the end of a run checks a healthy cluster.</summary>
    private static async Task RepairAllAsync(KahunaSimulationCluster cluster, SimulationClient client, RunState state, CancellationToken cancellationToken)
    {
        cluster.Record("repair every open fault");
        state.DisarmAll(cluster);
        cluster.CallGate.ClearRules();
        cluster.CallGate.DeliverAll();

        foreach ((int holder, Task<string?> hold) in state.Holds)
            client.Start(() => client.ReleaseSnapshotHoldAsync(holder, hold));

        state.Holds.Clear();

        foreach (KahunaSimulationNode node in cluster.Nodes)
        {
            node.Storage.ClearFaults();
            node.Storage.WriteLatencyMilliseconds = 0;
            node.Wal.ClearFaults();
            node.Wal.WriteLatencyMilliseconds = 0;
            node.Clock.WallClockOffsetMilliseconds = 0;

            if (node.Paused)
                cluster.Resume(node.Index);
        }

        cluster.RaftTransport.ClearLinkFaults();
        cluster.InterNode.UnblockAllLinks();

        foreach (KahunaSimulationNode node in cluster.Nodes)
        {
            cluster.Heal(node.Index);

            if (!node.IsRunning)
                await cluster.RestartAsync(node.Index, cancellationToken).ConfigureAwait(false);
        }
    }

    /// <summary>The state of one run that outlives a single action: the snapshot holds and the armed coordinator crashes.</summary>
    private sealed class RunState
    {
        private readonly Lock gate = new();

        /// <summary>The armed nodes, each with the transaction it stopped at its crash stage, or null. Guarded by <see cref="gate"/>.</summary>
        private readonly Dictionary<int, ParkedFinalize?> armed = [];

        /// <summary>The crash stage of each armed node. Guarded by <see cref="gate"/>.</summary>
        private readonly Dictionary<int, CoordinatorCrashStage> stages = [];

        /// <summary>The incarnation of each node whose peers all confirmed the staged commit. Used by the step check only.</summary>
        private readonly Dictionary<int, int> stagedCommitsConfirmed = [];

        /// <summary>
        /// Lets each node ask its peers whether they apply a staged commit, before its first commit needs the answer. A
        /// node asks at its first commit, which then takes two rounds. A run has few commits for each start of a node,
        /// so most of them would.
        /// </summary>
        public void ConfirmStagedCommits(KahunaSimulationCluster cluster)
        {
            foreach (KahunaSimulationNode node in cluster.Nodes)
            {
                if (!node.IsRunning || (stagedCommitsConfirmed.TryGetValue(node.Index, out int incarnation) && incarnation == node.Incarnation))
                    continue;

                if (((KahunaManager)node.Node!.Kahuna).KeyValues.StagedCommitGuard is { } guard
                    && guard.ConfirmedFor([.. Enumerable.Range(1, cluster.PartitionCount - 1).Select(partition => new DurablePartitionPrepare(partition, [], []))]))
                    stagedCommitsConfirmed[node.Index] = node.Incarnation;
            }
        }

        /// <summary>The nodes with an armed <see cref="KahunaActionKind.CutAfterClaim"/>. Guarded by <see cref="gate"/>.</summary>
        private readonly HashSet<int> cuts = [];

        /// <summary>The value of the open <see cref="KahunaActionKind.CrashInsideRound"/> of each node. Guarded by <see cref="gate"/>.</summary>
        private readonly Dictionary<int, long> roundCuts = [];

        /// <summary>
        /// The transactions whose coordinator crashed at their crash stage, and whether their client was told that they
        /// are committed. Used by the plan thread and the step check, one at a time.
        /// </summary>
        private readonly List<(DurableFinalizeInput Input, bool Answered)> crashed = [];

        /// <summary>
        /// A transaction that an armed node brought to its crash stage, the source that lets it go on (null when it did
        /// not stop there), and the step from which the node crashes.
        /// </summary>
        private sealed record ParkedFinalize(DurableFinalizeInput Input, TaskCompletionSource? Release, int CrashStep);

        /// <summary>The snapshot hold that each node took, by node index. Used by the plan thread only.</summary>
        public Dictionary<int, Task<string?>> Holds { get; } = [];

        /// <summary>The keys at which a split can cut the ranged key space, in ordinal order. Empty without range moves.</summary>
        public string[] SplitPoints { get; set; } = [];

        /// <summary>
        /// The most milliseconds that the wall clock of any node ran ahead of the simulated wall time during the run.
        /// Used by the plan thread only.
        /// </summary>
        public long MaxClockAheadMilliseconds { get; set; }

        /// <summary>
        /// Arms the node: the first transaction that its finalizer brings to <paramref name="stage"/> stops there, and
        /// the next step crashes the node. At the decision barrier every prepare is durable and nothing is decided.
        /// After the claim the written keys carry claimed intents and nothing durable exists. Inside the round the
        /// transaction does not stop: the calls of the node to one other node fail from the start of the round, and the
        /// node crashes some steps later, as <paramref name="roundCut"/> says.
        /// </summary>
        public void ArmCoordinatorCrash(KahunaSimulationCluster cluster, int index, CoordinatorCrashStage stage, long roundCut = 0)
        {
            lock (gate)
            {
                if (!armed.TryAdd(index, null))
                    return;

                stages[index] = stage;

                if (stage == CoordinatorCrashStage.InsideRound)
                    roundCuts[index] = roundCut;
            }

            DurableTransactionFinalizer finalizer = Finalizer(cluster.GetNode(index));

            if (stage == CoordinatorCrashStage.DecisionBarrier)
                finalizer.TestBeforeCommitDecisionHook = (input, cancellationToken) => Park(index, input, cancellationToken);
            else if (stage == CoordinatorCrashStage.AfterClaim)
                finalizer.TestAfterStagedIntentClaimHook = (input, cancellationToken) => Park(index, input, cancellationToken);
            else
                finalizer.TestAfterStagedIntentClaimHook = (input, _) =>
                {
                    if (TryClaimCrash(index, new ParkedFinalize(input, null, cluster.StepNumber + KahunaPlanVocabulary.RoundCutSteps(roundCut))))
                        cluster.InterNode.BlockLink(cluster.GetNode(index).Endpoint, RoundCutPeer(cluster, index, roundCut));

                    return Task.CompletedTask;
                };
        }

        /// <summary>
        /// Arms the node: the calls between it and <paramref name="peer"/> fail from the claim of the first two-phase
        /// transaction that its finalizer brings there. The transaction does not stop. A node that is armed to crash
        /// is not changed.
        /// </summary>
        public void ArmCutAfterClaim(KahunaSimulationCluster cluster, int index, int peer)
        {
            lock (gate)
            {
                if (armed.ContainsKey(index) || !cuts.Add(index))
                    return;
            }

            Finalizer(cluster.GetNode(index)).TestAfterStagedIntentClaimHook = (input, _) =>
            {
                lock (gate)
                {
                    if (!cuts.Remove(index))
                        return Task.CompletedTask;
                }

                string from = cluster.GetNode(index).Endpoint, to = cluster.GetNode(peer).Endpoint;
                cluster.InterNode.BlockDirection(from, to);
                cluster.InterNode.BlockDirection(to, from);
                cluster.Record($"cut node {index} from node {peer} after the claim of transaction {input.TransactionId}, anchor partition {input.AnchorPartitionId}");
                return Task.CompletedTask;
            };
        }

        private static string RoundCutPeer(KahunaSimulationCluster cluster, int index, long roundCut) =>
            cluster.GetNode(KahunaPlanVocabulary.RoundCutPeer(index, roundCut, cluster.NodeCount)).Endpoint;

        /// <summary>Repairs the link that a crash inside a round cut.</summary>
        private void EndRoundCut(KahunaSimulationCluster cluster, int index)
        {
            long roundCut;

            lock (gate)
            {
                if (!roundCuts.Remove(index, out roundCut))
                    return;
            }

            cluster.InterNode.UnblockLink(cluster.GetNode(index).Endpoint, RoundCutPeer(cluster, index, roundCut));
        }

        private Task Park(int index, DurableFinalizeInput input, CancellationToken cancellationToken)
        {
            TaskCompletionSource release = new(TaskCreationOptions.RunContinuationsAsynchronously);

            return TryClaimCrash(index, new ParkedFinalize(input, release, 0)) ? release.Task.WaitAsync(cancellationToken) : Task.CompletedTask;
        }

        /// <summary>Makes a transaction the one that the armed node crashes with. False when the node has one, or is not armed.</summary>
        private bool TryClaimCrash(int index, ParkedFinalize candidate)
        {
            lock (gate)
            {
                if (!armed.TryGetValue(index, out ParkedFinalize? parked) || parked is not null)
                    return false;

                armed[index] = candidate;
                return true;
            }
        }

        /// <summary>
        /// Runs after each step. An armed node with a transaction stopped at its crash stage crashes, and the journal
        /// names the transaction, its anchor and the state at the crash. An armed node that another action crashed
        /// is disarmed.
        /// </summary>
        public async Task CrashParkedCoordinatorsAsync(KahunaSimulationCluster cluster)
        {
            List<(int Index, ParkedFinalize? Parked, CoordinatorCrashStage Stage)> due;

            lock (gate)
            {
                if (armed.Count == 0)
                    return;

                due = [];

                foreach ((int index, ParkedFinalize? parked) in armed)
                {
                    if ((parked is not null && cluster.StepNumber >= parked.CrashStep) || !cluster.GetNode(index).IsRunning)
                        due.Add((index, parked, stages[index]));
                }

                foreach ((int index, _, _) in due)
                {
                    armed.Remove(index);
                    stages.Remove(index);
                }
            }

            foreach ((int index, ParkedFinalize? parked, CoordinatorCrashStage stage) in due)
            {
                KahunaSimulationNode node = cluster.GetNode(index);
                EndRoundCut(cluster, index);

                if (parked is null)
                    continue;

                if (node.IsRunning)
                {
                    ClearHooks(node);

                    DurableFinalizeInput input = parked.Input;
                    int anchorLeader = await cluster.GetLeaderIndexAsync(input.AnchorPartitionId).ConfigureAwait(false);
                    (int intents, string record, bool staged) = DescribeTransaction(cluster, input);

                    // A staged commit reaches the decision barrier after its client got the answer.
                    bool answered = stage == CoordinatorCrashStage.DecisionBarrier && staged;

                    string state = stage switch
                    {
                        CoordinatorCrashStage.DecisionBarrier => answered ? "answered as committed and undecided" : "prepared and undecided",
                        CoordinatorCrashStage.AfterClaim => "claimed and not prepared",
                        _ => "inside its round",
                    };

                    cluster.Record(
                        $"crash coordinator node {index} with transaction {input.TransactionId} {state}: " +
                        $"anchor partition {input.AnchorPartitionId} led by node {anchorLeader} ({(anchorLeader == index ? "local" : "remote")} anchor), " +
                        $"{intents} prepared intents, record {record}");

                    cluster.Crash(index);
                    crashed.Add((input, answered));
                }

                parked.Release?.TrySetException(new OperationCanceledException("The coordinator crashed at its crash stage."));
            }
        }

        /// <summary>
        /// Checks each transaction whose coordinator crashed at its crash stage, after the cluster converged: no node holds
        /// one of its prepared intents or an undecided record, and every node that keeps its record has one decision,
        /// which is a commit when the client was told so.
        /// </summary>
        public void CheckCrashedTransactions(KahunaSimulationCluster cluster)
        {
            foreach ((DurableFinalizeInput input, bool answered) in crashed)
            {
                TransactionDecision? decided = null;
                List<string> seen = [];

                foreach (KahunaSimulationNode node in cluster.Nodes)
                {
                    if (!node.IsRunning)
                        continue;

                    KeyValuesManager keyValues = ((KahunaManager)node.Node!.Kahuna).KeyValues;
                    TransactionRecord? record = keyValues.DurableTransactionRecordStore.Get(input.TransactionId, input.Epoch);
                    int intents = CountIntents(keyValues, input.TransactionId);
                    seen.Add($"node {node.Index}: {(record is null ? "no record" : record.Decision.ToString())}, {intents} intents");

                    if (intents > 0 || record is { Decision: TransactionDecision.Undecided or TransactionDecision.Staged })
                        throw Violation(cluster, input, seen);

                    if (record is null)
                        continue;

                    decided ??= record.Decision;

                    if (decided != record.Decision || (answered && record.Decision != TransactionDecision.Commit))
                        throw Violation(cluster, input, seen);
                }

                cluster.Record($"transaction {input.TransactionId} after its coordinator crash: {string.Join("; ", seen)}");
            }
        }

        private static InvariantViolationException Violation(KahunaSimulationCluster cluster, DurableFinalizeInput input, List<string> seen) =>
            new(CoordinatorCrashOutcome,
                $"Transaction {input.TransactionId}, whose coordinator crashed while it finalized the transaction, has no single outcome after convergence: {string.Join("; ", seen)}",
                cluster.StepNumber, null, null, null);

        private static (int Intents, string Record, bool Staged) DescribeTransaction(KahunaSimulationCluster cluster, DurableFinalizeInput input)
        {
            int intents = 0;
            bool staged = false;
            List<string> records = [];

            foreach (KahunaSimulationNode node in cluster.Nodes)
            {
                if (!node.IsRunning)
                    continue;

                KeyValuesManager keyValues = ((KahunaManager)node.Node!.Kahuna).KeyValues;
                intents += CountIntents(keyValues, input.TransactionId);

                if (keyValues.DurableTransactionRecordStore.Get(input.TransactionId, input.Epoch) is { } record)
                {
                    records.Add($"{record.Decision} on node {node.Index}");
                    staged |= record.Decision == TransactionDecision.Staged;
                }
            }

            return (intents, records.Count == 0 ? "absent" : string.Join(", ", records), staged);
        }

        private static int CountIntents(KeyValuesManager keyValues, HLCTimestamp transactionId)
        {
            int count = 0;

            foreach (PreparedIntent intent in keyValues.DurablePreparedIntentStore.Snapshot())
            {
                if (intent.TransactionId == transactionId)
                    count++;
            }

            return count;
        }

        private static DurableTransactionFinalizer Finalizer(KahunaSimulationNode node) =>
            ((KahunaManager)node.Node!.Kahuna).TransactionCoordinator.DurableFinalizerForTests;

        /// <summary>Disarms a node that did not crash. A transaction that it stopped goes on to its decision.</summary>
        public void Disarm(KahunaSimulationCluster cluster, int index)
        {
            ParkedFinalize? parked;

            lock (gate)
            {
                if (!armed.Remove(index, out parked))
                    return;

                stages.Remove(index);
            }

            Release(cluster, index, parked);
        }

        /// <summary>Disarms every node. A transaction that a node stopped goes on to its decision.</summary>
        public void DisarmAll(KahunaSimulationCluster cluster)
        {
            List<(int Index, ParkedFinalize? Parked)> all;

            lock (gate)
            {
                all = [.. armed.Select(pair => (pair.Key, pair.Value))];
                armed.Clear();
                stages.Clear();
                cuts.Clear();
            }

            foreach ((int index, ParkedFinalize? parked) in all)
                Release(cluster, index, parked);
        }

        private void Release(KahunaSimulationCluster cluster, int index, ParkedFinalize? parked)
        {
            EndRoundCut(cluster, index);

            KahunaSimulationNode node = cluster.GetNode(index);

            if (node.IsRunning)
                ClearHooks(node);

            parked?.Release?.TrySetResult();
        }

        private static void ClearHooks(KahunaSimulationNode node)
        {
            DurableTransactionFinalizer finalizer = Finalizer(node);
            finalizer.TestBeforeCommitDecisionHook = null;
            finalizer.TestAfterStagedIntentClaimHook = null;
        }
    }
}

/// <summary>Where an armed coordinator crash stops the next two-phase finalize of its node.</summary>
internal enum CoordinatorCrashStage
{
    /// <summary>At the commit decision barrier: every prepare is durable and nothing is decided.</summary>
    DecisionBarrier,

    /// <summary>After the participants answered the claim of the staged intents, before the first prepare.</summary>
    AfterClaim,

    /// <summary>Some steps after the durable round starts without its link to one node, so the prepares of some participants
    /// are durable and those of others never arrive.</summary>
    InsideRound,
}
