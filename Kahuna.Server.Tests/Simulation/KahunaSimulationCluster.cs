using System.Globalization;
using System.Text;
using Kahuna.Server.Communication.Internode;
using Kahuna.Server.KeyValues;
using Kahuna.Server.KeyValues.Ranges;
using Kahuna.Server.Persistence.Backend;
using Kahuna.Server.Time;
using Kommander;
using Kommander.Data;
using Kommander.Diagnostics;
using Kommander.Simulation;
using Kommander.Discovery;
using Kommander.Simulation.Time;
using Kommander.Simulation.Transport;
using Kommander.Simulation.WAL;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Logging.Abstractions;

namespace Kahuna.Server.Tests.Simulation;

/// <summary>
/// A cluster of real Kahuna nodes that runs on simulated time, with the faults that the harness owns.
///
/// <para><b>The parts.</b> Each node is a real <see cref="EmbeddedKahunaNode"/> built with the simulation hooks:
/// its clock reads one <see cref="VirtualTickSource"/>, its Raft log is a <see cref="SimulatedWAL"/>, its store is a
/// <see cref="SimulatedStorage"/>, and no timer of Kommander or of Kahuna runs on its own. The Raft messages go
/// through a <see cref="SimulatedTransport"/> that holds them, and the inter-node calls go through the in-memory
/// transport with a <see cref="SimulatedCallGate"/>.</para>
///
/// <para><b>One step</b> (<see cref="StepAsync"/>): advance the clock, post the Raft update-nodes tick when it is
/// due and the check-leader tick of every node, post the due Kahuna ticks of every node, deliver the Raft messages,
/// and settle. Then the invariants run.</para>
///
/// <para><b>Settle.</b> The schedulers of Kommander and Nixie keep their threads, and neither library offers a
/// public query that says a node has no queued work. A settle therefore runs rounds: deliver the held Raft
/// messages, then compare the counters of the transports, the logs, the stores and the clock with the round
/// before, and ask each actor system whether it is idle. A settle ends after
/// <see cref="KahunaSimulationOptions.QuietRounds"/> rounds with no change and every actor idle, or after
/// <see cref="KahunaSimulationOptions.StallRounds"/> rounds with no change while an actor waits for simulated time
/// or for a held call. The rounds wait one real millisecond each, which no node can see, because every timeout of a
/// node reads the simulated clock.</para>
///
/// <para>A client operation that did not reach its first wait yet (<see cref="TrackQueuedWork"/>) keeps every settle
/// open, because it runs on a thread of the pool and no counter shows it. A settle that ends while such work waits,
/// or while an actor is busy and no simulated wait, held call or held Raft message can explain it, is inconclusive:
/// <see cref="InconclusiveSettles"/> counts it and the journal names it. The settle cannot see a queued
/// continuation outside an actor, a queued job of a Kommander executor, or an ask that left an actor and did not
/// reach the next one.</para>
///
/// <para><b>Lifecycle.</b> A crash fences the incarnation (its log, its store and its inter-node view), drops what
/// the log and the store did not make durable, and disposes the dead incarnation while the harness keeps stepping.
/// A restart builds a new incarnation on the same log and store. A pause stops the ticks of a node and blocks its
/// links. An isolation blocks its links only.</para>
///
/// <para><b>Slow logs.</b> The Raft log of each node is in <see cref="SimulatedWriteLatencyMode.Blocking"/> mode: a
/// sync write holds its WAL thread until a step moves the clock past its latency, and partition work queued behind
/// it waits too. A step therefore does not wait for a membership refresh that such a write holds, and
/// <see cref="GetLeaderIndexAsync"/> skips a node whose leadership check it holds. With no latency, no write waits
/// and both run as before.</para>
/// </summary>
internal sealed class KahunaSimulationCluster : IAsyncDisposable
{
    private readonly KahunaSimulationOptions options;

    private readonly ILoggerFactory loggerFactory;

    private readonly MemoryInterNodeCommmunication interNode = new();

    private readonly KahunaSimulationNode[] nodes;

    private readonly SemaphoreSlim stepGate = new(1, 1);

    private readonly Lock journalGate = new();

    private readonly List<string> journal = [];

    private readonly List<string> fingerprints = [];

    private readonly List<RaftInvariantViolation> libraryViolations = [];

    private readonly HashSet<string> endpoints;

    private readonly Action<RaftInvariantViolation> onLibraryViolation;

    private readonly List<Func<KahunaSimulationCluster, int, Task>> stepChecks = [];

    private long nextUpdateNodesAt;

    private long nextPlacementPassAt;

    /// <summary>The replica sets that the journal holds last. Used by the stepping thread only.</summary>
    private string? recordedReplicaSets;

    private int activeSteppers;

    private bool disposed;

    /// <summary>
    /// The directory that holds one storage directory for each node. A node keeps the snapshots of its intent,
    /// record, receipt, range-map and floor stores there, as a node with a disk store does. The directory outlives
    /// a crash, as the simulated store does: a restarted node replays its log from the durability floor of its
    /// store, and these snapshots hold the state below that floor.
    /// </summary>
    private readonly string storageRoot = Path.Combine(Path.GetTempPath(), "kahuna-dst-" + Guid.NewGuid().ToString("N"));

    /// <summary>
    /// The files in the storage directories of the nodes, with their sizes, for a failure message. The nodes still run
    /// while the message is built, so a file can go away after the listing: its size reads "removed".
    /// </summary>
    public string DescribeStorageFiles()
    {
        if (!Directory.Exists(storageRoot))
            return "no storage files";

        return string.Join("; ", Directory.GetFiles(storageRoot, "*", SearchOption.AllDirectories)
            .Order(StringComparer.Ordinal)
            .Select(path => $"{Path.GetRelativePath(storageRoot, path)} {SizeOf(path)}"));
    }

    private static string SizeOf(string path)
    {
        try
        {
            return new FileInfo(path).Length.ToString(CultureInfo.InvariantCulture);
        }
        catch (Exception ex) when (ex is FileNotFoundException or DirectoryNotFoundException)
        {
            return "removed";
        }
    }

    private KahunaSimulationCluster(KahunaSimulationOptions options)
    {
        this.options = options;
        loggerFactory = options.LoggerFactory ?? NullLoggerFactory.Instance;
        Random = new Random(options.Seed);

        nodes = new KahunaSimulationNode[options.NodeCount];
        endpoints = new HashSet<string>(StringComparer.Ordinal);

        ILogger<IRaft> walLogger = loggerFactory.CreateLogger<IRaft>();

        for (int i = 0; i < options.NodeCount; i++)
        {
            string endpoint = $"localhost:{options.BasePort + i}";
            endpoints.Add(endpoint);

            NodeClock clock = new(Clock, options.WallEpoch);
            SimulatedStorage storage = new(endpoint, Clock.DelayAsync);

            // A sync write waits for its latency on the simulated clock and is durable when it returns, as on a slow
            // disk that keeps the fsync contract. With no latency, each write applies at once.
            SimulatedWAL wal = new(walLogger, () => Clock.LogicalMilliseconds, Clock)
            {
                WriteLatencyMode = SimulatedWriteLatencyMode.Blocking,
            };

            nodes[i] = new KahunaSimulationNode(i, endpoint, storage, wal, clock);
        }

        Invariants = new SimulationInvariants(this);
        AbandonedCalls = new AbandonedCalls(() => StepNumber);
        CallGate = new SimulatedCallGate(AbandonedCalls);
        interNode.InstallCallGate(CallGate);

        onLibraryViolation = violation =>
        {
            if (violation.LocalEndpoint is null || !endpoints.Contains(violation.LocalEndpoint))
                return;

            lock (journalGate)
                libraryViolations.Add(violation);
        };

        RaftInvariants.Violated += onLibraryViolation;
    }

    public KahunaSimulationOptions Options => options;

    /// <summary>The clock that every node reads.</summary>
    public VirtualTickSource Clock { get; } = new();

    /// <summary>The wire of the Raft messages. It holds every message until the harness delivers it.</summary>
    public SimulatedTransport RaftTransport { get; } = new() { HoldMessages = true };

    /// <summary>The in-memory inter-node transport that every node's view shares.</summary>
    public MemoryInterNodeCommmunication InterNode => interNode;

    /// <summary>The gate of the inter-node calls.</summary>
    public SimulatedCallGate CallGate { get; }

    /// <summary>The calls of the client and of the nodes that a caller stopped waiting for before they ended.</summary>
    public AbandonedCalls AbandonedCalls { get; }

    /// <summary>The random source of the harness, from the seed.</summary>
    public Random Random { get; }

    /// <summary>The checks that run after every step.</summary>
    public SimulationInvariants Invariants { get; }

    public IReadOnlyList<KahunaSimulationNode> Nodes => nodes;

    public int NodeCount => nodes.Length;

    /// <summary>The partitions that the cluster starts with: the meta partition and the data partitions.</summary>
    public int PartitionCount => options.InitialPartitions + 1;

    /// <summary>Every partition that <see cref="PartitionIds"/> found during the run, removed partitions included.</summary>
    private readonly SortedSet<int> seenPartitions = [];

    /// <summary>
    /// The partitions of the start, and every partition that the partition map of a running node holds now. A range
    /// split adds a partition and a range merge removes one, so the set changes during a run. In ascending order.
    /// </summary>
    public int[] PartitionIds()
    {
        SortedSet<int> ids = [];

        for (int partitionId = 0; partitionId < PartitionCount; partitionId++)
            ids.Add(partitionId);

        foreach (KahunaSimulationNode node in nodes)
        {
            if (!node.IsRunning)
                continue;

            try
            {
                foreach (Kommander.System.RaftPartitionRange range in node.Raft!.GetPartitionMap())
                    ids.Add(range.PartitionId);
            }
            catch (ObjectDisposedException)
            {
                // A node that a crash stopped in the meantime has no map to read.
            }
        }

        lock (seenPartitions)
            seenPartitions.UnionWith(ids);

        return [.. ids];
    }

    /// <summary>Every partition that the run found so far, removed partitions included. In ascending order.</summary>
    public int[] SeenPartitionIds()
    {
        PartitionIds();

        lock (seenPartitions)
            return [.. seenPartitions];
    }

    /// <summary>Steps run so far.</summary>
    public int StepNumber { get; private set; }

    /// <summary>Steps that a driven call ran because nothing else advanced time.</summary>
    public long DriveSteps { get; private set; }

    /// <summary>Settles that ended with an actor still busy.</summary>
    public long BusySettles { get; private set; }

    /// <summary>
    /// Settles that ended while work that can run was left: a client operation that did not reach its first wait, or a
    /// busy actor that no simulated wait, held call or held Raft message explains. Each one is in the journal.
    /// </summary>
    public long InconclusiveSettles { get; private set; }

    /// <summary>Counts of client operations that did not reach their first wait yet. See <see cref="TrackQueuedWork"/>.</summary>
    private readonly List<Func<int>> queuedWork = [];

    /// <summary>
    /// Adds a count of operations that a client started on the thread pool and that did not reach their first wait yet.
    /// A settle does not end while the count is above zero, up to
    /// <see cref="KahunaSimulationOptions.MaxSettleRounds"/> rounds.
    /// </summary>
    internal void TrackQueuedWork(Func<int> queued)
    {
        lock (queuedWork)
            queuedWork.Add(queued);
    }

    private int QueuedWork()
    {
        int total = 0;

        lock (queuedWork)
        {
            foreach (Func<int> queued in queuedWork)
                total += queued();
        }

        return total;
    }

    /// <summary>When true, the state of the cluster is recorded after every step (see <see cref="Fingerprints"/>).</summary>
    public bool RecordFingerprints { get; set; }

    /// <summary>The events of the run, in order, each with its step number.</summary>
    public IReadOnlyList<string> Journal
    {
        get
        {
            lock (journalGate)
                return journal.ToArray();
        }
    }

    /// <summary>The state of the cluster after each step, when <see cref="RecordFingerprints"/> is on.</summary>
    public IReadOnlyList<string> Fingerprints
    {
        get
        {
            lock (journalGate)
                return fingerprints.ToArray();
        }
    }

    /// <summary>The Raft library invariant reports of this cluster's nodes.</summary>
    public IReadOnlyList<RaftInvariantViolation> LibraryViolations
    {
        get
        {
            lock (journalGate)
                return libraryViolations.ToArray();
        }
    }

    /// <summary>Adds a check that runs after every step, with the step number.</summary>
    public void AddStepCheck(Func<KahunaSimulationCluster, int, Task> check) => stepChecks.Add(check);

    /// <summary>
    /// Builds the cluster, starts every node and drives the run until every node has joined and every partition
    /// has a leader.
    /// </summary>
    public static async Task<KahunaSimulationCluster> StartAsync(KahunaSimulationOptions options, CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(options);
        ArgumentOutOfRangeException.ThrowIfLessThan(options.NodeCount, 1);

        KahunaSimulationCluster cluster = new(options);

        try
        {
            for (int i = 0; i < cluster.nodes.Length; i++)
                cluster.BuildIncarnation(cluster.nodes[i]);

            cluster.PublishRoutes();

            List<Task> starts = new(cluster.nodes.Length);

            foreach (KahunaSimulationNode node in cluster.nodes)
            {
                node.Start = node.Node!.StartAsync(cancellationToken);
                starts.Add(node.Start);
            }

            await cluster.DriveAsync(Task.WhenAll(starts), cancellationToken).ConfigureAwait(false);
            await cluster.WaitForLeadersAsync(cancellationToken).ConfigureAwait(false);

            // The periodic work of each node starts at step 0. A fixed start length gives every run the same phase.
            while (cluster.StepNumber < options.MinimumStartSteps)
                await cluster.StepAsync(cancellationToken).ConfigureAwait(false);

            return cluster;
        }
        catch
        {
            await cluster.DisposeAsync().ConfigureAwait(false);
            throw;
        }
    }

    public KahunaSimulationNode GetNode(int index) => nodes[CheckIndex(index)];

    /// <summary>Records an event of the run under the current step.</summary>
    public void Record(string message)
    {
        lock (journalGate)
            journal.Add($"[{StepNumber}] {message}");
    }

    /// <summary>
    /// One step: advance the clock, post the ticks, deliver the Raft messages, settle, and run the invariants.
    /// </summary>
    public async Task StepAsync(CancellationToken cancellationToken) =>
        await StepAsync(options.StepMilliseconds, cancellationToken).ConfigureAwait(false);

    /// <inheritdoc cref="StepAsync(CancellationToken)"/>
    public async Task StepAsync(long advanceMilliseconds, CancellationToken cancellationToken)
    {
        Interlocked.Increment(ref activeSteppers);

        try
        {
            await stepGate.WaitAsync(cancellationToken).ConfigureAwait(false);

            try
            {
                await StepCoreAsync(advanceMilliseconds, cancellationToken).ConfigureAwait(false);
            }
            finally
            {
                stepGate.Release();
            }
        }
        finally
        {
            Interlocked.Decrement(ref activeSteppers);
        }
    }

    /// <summary>
    /// Settles the cluster at the current simulated time: delivers the Raft messages and waits until nothing changes.
    /// Runs no tick and no invariant. Waits for a step that runs on another caller.
    /// </summary>
    public async Task QuiesceAsync(CancellationToken cancellationToken)
    {
        await stepGate.WaitAsync(cancellationToken).ConfigureAwait(false);

        try
        {
            await SettleAsync(cancellationToken).ConfigureAwait(false);
        }
        finally
        {
            stepGate.Release();
        }
    }

    /// <summary>Runs <paramref name="count"/> steps.</summary>
    public async Task RunStepsAsync(int count, CancellationToken cancellationToken)
    {
        for (int i = 0; i < count; i++)
            await StepAsync(cancellationToken).ConfigureAwait(false);
    }

    /// <summary>
    /// Waits for <paramref name="task"/> while the run goes on. When the task waits and no other caller steps, this
    /// caller steps, because the task can wait for simulated time.
    /// </summary>
    /// <exception cref="TimeoutException">The task did not finish within <see cref="KahunaSimulationOptions.MaxDriveSteps"/> steps.</exception>
    public async Task DriveAsync(Task task, CancellationToken cancellationToken)
    {
        await DriveCoreAsync(task, cancellationToken).ConfigureAwait(false);
        await task.ConfigureAwait(false);
    }

    /// <inheritdoc cref="DriveAsync(Task, CancellationToken)"/>
    public async Task<T> DriveAsync<T>(Task<T> task, CancellationToken cancellationToken)
    {
        await DriveCoreAsync(task, cancellationToken).ConfigureAwait(false);
        return await task.ConfigureAwait(false);
    }

    /// <summary>Starts <paramref name="operation"/> and drives the run until it finishes.</summary>
    public Task<T> RunAsync<T>(Func<CancellationToken, Task<T>> operation, CancellationToken cancellationToken) =>
        DriveAsync(operation(cancellationToken), cancellationToken);

    private async Task DriveCoreAsync(Task task, CancellationToken cancellationToken)
    {
        for (int step = 0; step <= options.MaxDriveSteps; step++)
        {
            if (task.IsCompleted)
                return;

            // Let the work that needs no simulated time finish first, so the step count of an operation does not
            // depend on how fast the machine runs it.
            await QuiesceAsync(cancellationToken).ConfigureAwait(false);

            if (task.IsCompleted)
                return;

            if (Volatile.Read(ref activeSteppers) == 0)
            {
                DriveSteps++;
                await StepAsync(cancellationToken).ConfigureAwait(false);
            }
        }

        if (!task.IsCompleted)
            throw new TimeoutException(
                $"The driven task did not finish within {options.MaxDriveSteps} steps (step {StepNumber}, simulated " +
                $"{Clock.LogicalMilliseconds - VirtualTickSource.BaseLogicalMilliseconds} ms). {DescribeState()}");
    }

    private async Task StepCoreAsync(long advanceMilliseconds, CancellationToken cancellationToken)
    {
        ObjectDisposedException.ThrowIf(disposed, this);

        if (advanceMilliseconds > 0)
            Clock.AdvanceBy(advanceMilliseconds);

        StepNumber++;

        // The membership refresh runs on its own cadence in production. The routing table is empty until it ran
        // once, and a partition with no peers can neither campaign nor replicate.
        if (Clock.LogicalMilliseconds >= nextUpdateNodesAt)
        {
            nextUpdateNodesAt = Clock.LogicalMilliseconds + options.UpdateNodesIntervalMilliseconds;

            foreach (KahunaSimulationNode node in nodes)
            {
                if (node.IsRunning && !node.Paused)
                    await RefreshMembershipAsync(node, cancellationToken).ConfigureAwait(false);
            }
        }

        foreach (KahunaSimulationNode node in nodes)
        {
            if (node.IsRunning && !node.Paused)
                node.Raft!.TimerService.TriggerCheckLeader();
        }

        // The placement pass acts only on the leader of the meta partition; each node gets the call, as the
        // production timer gives it.
        if (options.PlacementPassIntervalMilliseconds > 0 && Clock.LogicalMilliseconds >= nextPlacementPassAt)
        {
            nextPlacementPassAt = Clock.LogicalMilliseconds + options.PlacementPassIntervalMilliseconds;

            foreach (KahunaSimulationNode node in nodes)
            {
                if (node.IsRunning && !node.Paused)
                    node.Raft!.TimerService.TriggerPlacement();
            }
        }

        foreach (KahunaSimulationNode node in nodes)
        {
            if (!node.IsRunning || node.Paused)
                continue;

            int index = node.Index;
            node.Node!.Ticker.PostDue(name => Record($"tick {name} on node {index}"));
        }

        await RaftTransport.DeliverAll().ConfigureAwait(false);
        await SettleAsync(cancellationToken).ConfigureAwait(false);

        if (options.PlacementPassIntervalMilliseconds > 0)
            RecordReplicaSets();

        if (RecordFingerprints)
        {
            string fingerprint = Fingerprint();

            lock (journalGate)
                fingerprints.Add(fingerprint);
        }

        if (options.FailOnLibraryInvariant)
            Invariants.CheckLibraryViolations(StepNumber, LibraryViolations);

        await Invariants.CheckStepAsync(StepNumber).ConfigureAwait(false);

        foreach (Func<KahunaSimulationCluster, int, Task> check in stepChecks)
            await check(this, StepNumber).ConfigureAwait(false);
    }

    /// <summary>
    /// Runs settle rounds until the cluster shows no change. See the class summary for the rule.
    /// </summary>
    public async Task SettleAsync(CancellationToken cancellationToken)
    {
        long[]? previous = null;
        int quiet = 0;
        int busyQuiet = 0;
        int queued = 0;

        for (int round = 0; round < options.MaxSettleRounds; round++)
        {
            cancellationToken.ThrowIfCancellationRequested();

            int delivered = await RaftTransport.DeliverAll().ConfigureAwait(false);

            long[] counters = ReadCounters();
            bool idle = AllActorsIdle();
            bool unchanged = delivered == 0 && previous is not null && counters.AsSpan().SequenceEqual(previous);

            previous = counters;
            queued = QueuedWork();

            if (queued > 0)
            {
                // The operation runs as soon as the pool gives it a thread, and then it changes the counters.
                quiet = 0;
                busyQuiet = 0;
            }
            else if (unchanged)
            {
                if (idle && ++quiet >= options.QuietRounds)
                    return;

                if (!idle && ++busyQuiet >= options.StallRounds)
                {
                    BusySettles++;

                    if (!ExternallyBlocked())
                        RecordInconclusiveSettle("an actor stayed busy with no simulated wait, held call or held Raft message");

                    return;
                }
            }
            else
            {
                quiet = 0;
                busyQuiet = 0;
            }

            await Task.Delay(1, cancellationToken).ConfigureAwait(false);
        }

        if (queued > 0)
        {
            RecordInconclusiveSettle($"{queued} client operations did not reach their first wait in {options.MaxSettleRounds} rounds");
            return;
        }

        throw new TimeoutException($"The cluster did not settle within {options.MaxSettleRounds} rounds at step {StepNumber}. {DescribeState()}");
    }

    /// <summary>
    /// Real time that <see cref="AwaitUnlessHeldByClockAsync"/> waits for work while the node's log holds a write
    /// that waits on the clock. Work that is only slow ends in microseconds.
    /// </summary>
    private static readonly TimeSpan ClockWaitGrace = TimeSpan.FromMilliseconds(10);

    /// <summary>Membership refreshes that a step left running because a write on the clock held them, by node.</summary>
    private readonly Dictionary<int, (int Incarnation, Task Refresh)> heldRefreshes = [];

    /// <summary>
    /// True while the log of <paramref name="node"/> holds a sync write that waits for the clock to reach a time still
    /// ahead. Only a step ends that wait.
    /// </summary>
    private bool WaitsOnClock(KahunaSimulationNode node) =>
        node.Wal.NextWriteDueMilliseconds is { } due && due > Clock.LogicalMilliseconds;

    /// <summary>
    /// Waits for <paramref name="task"/>, and stops when the task still runs <see cref="ClockWaitGrace"/> after the log
    /// of <paramref name="node"/> started to hold a write that waits on the clock. Returns true when the task finished.
    /// <para>The caller holds the step, so the clock cannot move until it returns. Partition work queued behind the
    /// write cannot end before the next step. A fault of a task left running is observed here.</para>
    /// </summary>
    private async Task<bool> AwaitUnlessHeldByClockAsync(KahunaSimulationNode node, Task task, CancellationToken cancellationToken)
    {
        long? heldSince = null;

        while (!task.IsCompleted)
        {
            await Task.WhenAny(task, Task.Delay(1, cancellationToken)).ConfigureAwait(false);
            cancellationToken.ThrowIfCancellationRequested();

            if (task.IsCompleted)
                break;

            if (!WaitsOnClock(node))
            {
                heldSince = null;
                continue;
            }

            heldSince ??= Environment.TickCount64;

            if (Environment.TickCount64 - heldSince.Value < ClockWaitGrace.TotalMilliseconds)
                continue;

            _ = task.ContinueWith(
                static finished => _ = finished.Exception,
                CancellationToken.None,
                TaskContinuationOptions.OnlyOnFaulted | TaskContinuationOptions.ExecuteSynchronously,
                TaskScheduler.Default);

            return false;
        }

        await task.ConfigureAwait(false);
        return true;
    }

    /// <summary>
    /// Runs the membership refresh of <paramref name="node"/>. The refresh can wait for partition work that a write on
    /// the clock holds. Then the step leaves it running, and the node starts no second refresh until it ends, as the
    /// production timer does.
    /// </summary>
    private async Task RefreshMembershipAsync(KahunaSimulationNode node, CancellationToken cancellationToken)
    {
        if (heldRefreshes.TryGetValue(node.Index, out (int Incarnation, Task Refresh) held))
        {
            if (held.Incarnation == node.Incarnation && !held.Refresh.IsCompleted)
                return;

            heldRefreshes.Remove(node.Index);
        }

        Task refresh = node.Raft!.UpdateNodes();

        if (!await AwaitUnlessHeldByClockAsync(node, refresh, cancellationToken).ConfigureAwait(false))
        {
            heldRefreshes[node.Index] = (node.Incarnation, refresh);
            Record($"membership refresh of node {node.Index} left running behind a write that waits on the clock");
        }
    }

    /// <summary>
    /// Writes the replica sets of the data partitions to the journal when they change, as the partition map of the first
    /// running node that is not paused holds them.
    /// </summary>
    private void RecordReplicaSets()
    {
        KahunaSimulationNode? reader = null;

        foreach (KahunaSimulationNode node in nodes)
        {
            if (node.IsRunning && !node.Paused)
            {
                reader = node;
                break;
            }
        }

        if (reader is null)
            return;

        StringBuilder text = new();

        try
        {
            foreach (Kommander.System.RaftPartitionRange range in reader.Raft!.GetPartitionMap().OrderBy(range => range.PartitionId))
            {
                if (range.State != Kommander.System.RaftPartitionState.Active || range.Replicas.Count == 0)
                    continue;

                text.Append(" p").Append(range.PartitionId).Append(" [");

                for (int i = 0; i < range.Replicas.Count; i++)
                {
                    Kommander.System.RaftReplica replica = range.Replicas[i];

                    if (i > 0)
                        text.Append(", ");

                    text.Append(NodeNameOf(replica.Endpoint)).Append(' ').Append(replica.Role);
                }

                text.Append(']');
            }
        }
        catch (ObjectDisposedException)
        {
            return;
        }

        string described = text.ToString();

        if (string.Equals(described, recordedReplicaSets, StringComparison.Ordinal))
            return;

        recordedReplicaSets = described;
        Record($"replica sets as node {reader.Index} sees them:{described}");
    }

    private string NodeNameOf(string endpoint)
    {
        foreach (KahunaSimulationNode node in nodes)
        {
            if (string.Equals(node.Endpoint, endpoint, StringComparison.Ordinal))
                return "n" + node.Index;
        }

        return endpoint;
    }

    /// <summary>True when a simulated wait, a held inter-node call or a held Raft message can explain a busy actor.</summary>
    private bool ExternallyBlocked() =>
        Clock.PendingDelayCount > 0 || CallGate.Held.Count > 0 || RaftTransport.PendingCount > 0;

    private void RecordInconclusiveSettle(string reason)
    {
        InconclusiveSettles++;
        Record($"inconclusive settle: {reason}");
    }

    private bool AllActorsIdle()
    {
        bool idle = true;

        foreach (KahunaSimulationNode node in nodes)
            idle &= node.ActorsIdle();

        return idle;
    }

    private long[] ReadCounters()
    {
        int[] partitionIds = PartitionIds();
        long[] counters = new long[8 + nodes.Length * (3 + 2 * partitionIds.Length)];
        int i = 0;

        counters[i++] = RaftTransport.DeliveredCount;
        counters[i++] = RaftTransport.PendingCount;
        counters[i++] = RaftTransport.DroppedCount;
        counters[i++] = CallGate.Admitted;
        counters[i++] = CallGate.Completed;
        counters[i++] = Clock.PendingDelayCount;
        counters[i++] = Clock.CompletedDelayCount;
        counters[i++] = CallGate.Held.Count;

        foreach (KahunaSimulationNode node in nodes)
        {
            SimulatedWalCounters wal = node.Wal.Counters;
            counters[i++] = wal.Writes + wal.MetadataWrites + wal.Compactions + wal.Truncations;
            counters[i++] = node.Storage.Writes + node.Storage.FailedWrites;
            counters[i++] = node.Storage.PendingWrites;

            foreach (int partitionId in partitionIds)
            {
                counters[i++] = node.IsRunning ? node.Raft!.GetCommitIndex(partitionId) : -1;
                counters[i++] = node.Wal.GetMaxLog(partitionId);
            }
        }

        return counters;
    }

    /// <summary>Drives the run until every running node knows a leader for every partition it hosts.</summary>
    public async Task WaitForLeadersAsync(CancellationToken cancellationToken)
    {
        for (int step = 0; step <= options.MaxDriveSteps; step++)
        {
            if (await AllPartitionsLedAsync().ConfigureAwait(false))
                return;

            await StepAsync(cancellationToken).ConfigureAwait(false);
        }

        throw new TimeoutException($"Not every partition had a leader within {options.MaxDriveSteps} steps. {DescribeState()}");
    }

    /// <summary>
    /// Steps until <see cref="SimulationInvariants.CheckConverged"/> passes: no prepared intent stays and every store
    /// agrees. While an intent stays the run only steps. When none stays, every running node flushes and the stores
    /// are compared. Call it after the faults are repaired. An intent that its transaction left behind is resolved
    /// some seconds of simulated time after its decision deadline, so give enough steps for that.
    /// </summary>
    /// <exception cref="InvariantViolationException">The cluster did not converge within <paramref name="maxSteps"/> steps.</exception>
    public async Task WaitForConvergenceAsync(int maxSteps, CancellationToken cancellationToken)
    {
        InvariantViolationException? violation = null;

        for (int step = 0; step <= maxSteps; step++)
        {
            if (!AnyPreparedIntent())
            {
                List<Task> flushes = [];

                foreach (KahunaSimulationNode node in nodes)
                {
                    if (node.IsRunning)
                        flushes.Add(node.Node!.FlushAsync());
                }

                await DriveAsync(Task.WhenAll(flushes), cancellationToken).ConfigureAwait(false);
            }

            violation = Invariants.CheckConverged(StepNumber);

            if (violation is null)
            {
                Record("converged");
                return;
            }

            // A slow convergence names what it still waits for, so a run that converges late can be read.
            if (step > 0 && step % 400 == 0)
                Record($"not converged after {step} steps: {violation.Message}");

            if (step < maxSteps)
                await StepAsync(cancellationToken).ConfigureAwait(false);
        }

        throw violation!;
    }

    private bool AnyPreparedIntent()
    {
        foreach (KahunaSimulationNode node in nodes)
        {
            if (node.IsRunning && ((KahunaManager)node.Node!.Kahuna).KeyValues.DurablePreparedIntentStore.Count > 0)
                return true;
        }

        return false;
    }

    /// <summary>
    /// Moves the leadership of each partition to node <c>partitionId % NodeCount</c>, so the calls of a transaction
    /// that touches several partitions cross between nodes.
    /// </summary>
    public async Task SpreadLeadersAsync(CancellationToken cancellationToken)
    {
        for (int partitionId = 0; partitionId < PartitionCount; partitionId++)
        {
            int wanted = partitionId % nodes.Length;

            for (int attempt = 0; attempt < 10; attempt++)
            {
                int leader = await GetLeaderIndexAsync(partitionId).ConfigureAwait(false);

                if (leader == wanted)
                    break;

                if (leader >= 0)
                {
                    int partition = partitionId;
                    RaftManager raft = nodes[leader].Raft!;
                    RaftOperationStatus status = await DriveAsync(
                        raft.TransferLeadershipAsync(partition, nodes[wanted].Endpoint, cancellationToken), cancellationToken).ConfigureAwait(false);

                    Record($"transfer leadership of partition {partitionId} from node {leader} to node {wanted}: {status}");
                }

                await RunStepsAsync(4, cancellationToken).ConfigureAwait(false);
            }

            if (await GetLeaderIndexAsync(partitionId).ConfigureAwait(false) != wanted)
                throw new InvalidOperationException($"Partition {partitionId} did not move to node {wanted}. {DescribeState()}");
        }
    }

    private async Task<bool> AllPartitionsLedAsync()
    {
        for (int partitionId = 0; partitionId < PartitionCount; partitionId++)
        {
            if (await GetLeaderIndexAsync(partitionId).ConfigureAwait(false) < 0)
                return false;
        }

        return true;
    }

    /// <summary>
    /// The index of the running node that leads <paramref name="partitionId"/>, or -1. A node whose leadership check
    /// waits behind a write on the clock is skipped: the check cannot end before the next step.
    /// </summary>
    public async Task<int> GetLeaderIndexAsync(int partitionId)
    {
        foreach (KahunaSimulationNode node in nodes)
        {
            if (!node.IsRunning || node.Paused)
                continue;

            try
            {
                ValueTask<bool> quick = node.Raft!.AmILeaderQuick(partitionId);

                if (quick.IsCompletedSuccessfully)
                {
                    if (quick.Result)
                        return node.Index;

                    continue;
                }

                Task<bool> check = quick.AsTask();

                if (await AwaitUnlessHeldByClockAsync(node, check, CancellationToken.None).ConfigureAwait(false) && check.Result)
                    return node.Index;
            }
            catch (Exception ex) when (ex is RaftException or PartitionNotHostedException or ObjectDisposedException)
            {
                // A node that does not host the partition, or one still joining, does not lead it.
            }
        }

        return -1;
    }

    /// <summary>
    /// Crashes a node: fences its incarnation, drops the state that its log and its store did not make durable, and
    /// disposes the dead incarnation in the background.
    /// </summary>
    public void Crash(int index)
    {
        KahunaSimulationNode node = GetNode(index);

        if (!node.IsRunning)
            throw new InvalidOperationException($"Node {index} is not running.");

        Record($"crash node {index}");

        node.State = SimulationNodeState.Crashed;
        node.Paused = false;
        node.ForgetActorWait();

        // The network first, so the dead node neither answers nor sends from now on, and each call that runs on it
        // ends for its caller.
        node.View?.Fence();
        node.CloseConnection();
        RaftTransport.PartitionNode(node.Endpoint);
        PublishRoutes();

        // The log and the store crash at the same instant. The power goes first: a sync write that waits on the clock
        // holds the fence of its incarnation, and the power cut fails it, so the fence does not wait for a step.
        node.Wal.CutPower();
        node.IncarnationWal?.Fence();
        node.Storage.Crash();
        node.Wal.Crash();

        node.StopWatchingPlacement();
        Invariants.ForgetIncarnation(node);

        EmbeddedKahunaNode dead = node.Node!;
        node.Disposal = Task.Run(async () => await dead.DisposeAsync().ConfigureAwait(false));
    }

    /// <summary>
    /// Restarts a crashed or stopped node on its log and its store, and drives the run until the new incarnation
    /// has started.
    /// </summary>
    public async Task RestartAsync(int index, CancellationToken cancellationToken)
    {
        KahunaSimulationNode node = GetNode(index);

        if (node.IsRunning)
            throw new InvalidOperationException($"Node {index} is running.");

        if (node.Disposal is { } disposal)
        {
            await DriveAsync(disposal, cancellationToken).ConfigureAwait(false);
            node.Disposal = null;
        }

        Record($"restart node {index}");

        RaftTransport.HealPartition(node.Endpoint);
        BuildIncarnation(node);
        PublishRoutes();

        node.Start = node.Node!.StartAsync(cancellationToken);
        await DriveAsync(node.Start, cancellationToken).ConfigureAwait(false);
    }

    /// <summary>Stops a node cleanly and drives the run until its disposal ends. Every write it made is durable.</summary>
    public async Task StopAsync(int index, CancellationToken cancellationToken)
    {
        KahunaSimulationNode node = GetNode(index);

        if (!node.IsRunning)
            throw new InvalidOperationException($"Node {index} is not running.");

        Record($"stop node {index}");

        node.State = SimulationNodeState.Stopped;
        node.ForgetActorWait();
        node.StopWatchingPlacement();
        Invariants.ForgetIncarnation(node);

        // The node takes no Raft message while it stops: its partition executors refuse new work.
        RaftTransport.PartitionNode(node.Endpoint);

        // The dispose of Raft joins the WAL threads before its first await. It runs on the pool, so this caller can
        // move the clock for a sync write that waits.
        EmbeddedKahunaNode stopping = node.Node!;
        Task disposal = Task.Run(async () => await stopping.DisposeAsync().ConfigureAwait(false), cancellationToken);
        await DriveAsync(disposal, cancellationToken).ConfigureAwait(false);

        node.View?.Fence();
        node.CloseConnection();
        PublishRoutes();
        node.Storage.Close();
    }

    /// <summary>Stops the ticks of a node and blocks its links, as a process that the host does not schedule.</summary>
    public void Pause(int index)
    {
        KahunaSimulationNode node = GetNode(index);
        Record($"pause node {index}");
        node.Paused = true;
        SetLinks(index, blocked: true);
    }

    /// <summary>Resumes a paused node.</summary>
    public void Resume(int index)
    {
        KahunaSimulationNode node = GetNode(index);
        Record($"resume node {index}");
        node.Paused = false;
        SetLinks(index, blocked: false);
    }

    /// <summary>Blocks every link between a node and the others, on both transports. The node keeps running.</summary>
    public void Isolate(int index)
    {
        Record($"isolate node {index}");
        SetLinks(CheckIndex(index), blocked: true);
    }

    /// <summary>
    /// Removes the blocks that <see cref="Isolate"/> or <see cref="Pause"/> set, and every blocked link and direction
    /// between the node and another node.
    /// </summary>
    public void Heal(int index)
    {
        Record($"heal node {index}");
        SetLinks(CheckIndex(index), blocked: false);
    }

    private void SetLinks(int index, bool blocked)
    {
        string endpoint = nodes[index].Endpoint;

        foreach (KahunaSimulationNode other in nodes)
        {
            if (other.Index == index)
                continue;

            if (blocked)
            {
                RaftTransport.BlockLink(endpoint, other.Endpoint);
                RaftTransport.BlockLink(other.Endpoint, endpoint);
                interNode.BlockLink(endpoint, other.Endpoint);
                interNode.BlockLink(other.Endpoint, endpoint);
            }
            else
            {
                RaftTransport.UnblockLink(endpoint, other.Endpoint);
                RaftTransport.UnblockLink(other.Endpoint, endpoint);
                interNode.UnblockLink(endpoint, other.Endpoint);
                interNode.UnblockLink(other.Endpoint, endpoint);
                interNode.UnblockDirection(endpoint, other.Endpoint);
                interNode.UnblockDirection(other.Endpoint, endpoint);
            }
        }
    }

    private void BuildIncarnation(KahunaSimulationNode node)
    {
        node.Incarnation++;

        IncarnationWal incarnationWal = new(node.Wal);
        MemoryInterNodeCommmunication view = interNode.ForNode(node.Endpoint);

        EmbeddedKahunaOptions nodeOptions = BuildNodeOptions(node, incarnationWal);

        List<RaftNode> peers = new(nodes.Length - 1);
        foreach (KahunaSimulationNode other in nodes)
        {
            if (other.Index != node.Index)
                peers.Add(new RaftNode(other.Endpoint));
        }

        EmbeddedKahunaNode built = new(nodeOptions, view, RaftTransport, new StaticDiscovery(peers), loggerFactory);

        // A driven node runs its log on the driving thread, which a write that waits on the clock would hold forever.
        node.Wal.ThrowIfDrivenAndBlocking(((RaftManager)built.Raft).SchedulingDriver);

        if (options.WrapDurabilityProvider is { } wrap)
        {
            RaftConfiguration raftConfiguration = ((RaftManager)built.Raft).Configuration;
            raftConfiguration.ApplicationDurabilityProvider = wrap(node.Index, raftConfiguration.ApplicationDurabilityProvider);
        }

        // Kommander promotes a learner after it stayed caught up for this window, measured on the wall clock. A window
        // of 0 promotes it at the next pass that finds it caught up, so the simulated time alone sets when that is.
        if (options.PlacementPassIntervalMilliseconds > 0)
            ((RaftManager)built.Raft).Configuration.LearnerPromotionStableWindow = TimeSpan.Zero;

        node.IncarnationWal = incarnationWal;
        node.View = view;
        node.Node = built;

        // A copy of a partition that the incarnation deletes is not compared with the copy that it gets later.
        int incarnation = node.Incarnation;
        PartitionPlacementView placement = new(built.Raft);
        placement.HostedPartitionsChanged += (_, lost) =>
        {
            if (lost.Count == 0)
                return;

            Record($"node {node.Index} incarnation {incarnation} stopped hosting partition(s) {string.Join(' ', lost.Order())}");
            Invariants.NoteCopiesDeleted(node.Index, incarnation, lost);
        };
        node.WatchPlacement(placement);
        node.OpenConnection();
        CallGate.Connect(built.Kahuna, node.Connection);
        node.State = SimulationNodeState.Running;
        node.ForgetActorWait();

        Record($"node {node.Index} incarnation {node.Incarnation} built");
    }

    private EmbeddedKahunaOptions BuildNodeOptions(KahunaSimulationNode node, IncarnationWal incarnationWal)
    {
        EmbeddedSimulationHooks hooks = new()
        {
            CreateClock = _ => node.Clock,
            EnableRaftInternalTimers = false,
            EnableRaftInternalSchedulingThreads = true,
            ElectionTimeoutSeed = options.Seed * 7919,
            EnableKahunaInternalTimers = false,
            Seed = options.Seed,
            InstallProcessFaultPolicy = false,
            CreatePersistenceBackend = (_, _) => node.Storage.Open(),
            CreateWal = (_, _) => incarnationWal,
        };

        EmbeddedKahunaOptions nodeOptions = new()
        {
            NodeName = $"sim-{node.Index + 1}",
            NodeId = node.Index + 1,
            Host = "localhost",
            Port = options.BasePort + node.Index,
            InitialPartitions = options.InitialPartitions,
            Storage = "memory",
            WalStorage = "memory",
            StoragePath = Directory.CreateDirectory(Path.Combine(storageRoot, $"node-{node.Index}")).FullName,
            // One revision for every incarnation, as a server keeps it: an empty one gives each start a new revision,
            // and a restarted node then finds none of the snapshots that its last incarnation wrote.
            StorageRevision = "sim",
            ReadIOThreads = 1,
            WriteIOThreads = 1,
            PartitionExecutorPoolSize = 1,
            KeyValueWorkers = 4,
            LocksWorkers = 2,
            SequencerWorkers = 2,
            BackgroundWriterWorkers = 1,
            KeyValueWritePreciseWake = false,
            DirtyObjectsWriterDelay = 200,
            HeartbeatInterval = TimeSpan.FromMilliseconds(75),
            VotingTimeout = TimeSpan.FromMilliseconds(600),
            CheckLeaderInterval = TimeSpan.FromMilliseconds(options.StepMilliseconds),
            TimerInitialDelay = TimeSpan.FromMilliseconds(options.StepMilliseconds),
            UpdateNodesInterval = TimeSpan.FromMilliseconds(options.UpdateNodesIntervalMilliseconds),
            StartElectionTimeout = 300,
            EndElectionTimeout = 600,
            Simulation = hooks,
        };

        options.ConfigureNode?.Invoke(nodeOptions);
        return nodeOptions;
    }

    /// <summary>Publishes the running nodes to both transports.</summary>
    private void PublishRoutes()
    {
        Dictionary<string, IKahuna> kahunaRoutes = new(nodes.Length, StringComparer.Ordinal);
        Dictionary<string, IRaft> raftRoutes = new(nodes.Length, StringComparer.Ordinal);

        foreach (KahunaSimulationNode node in nodes)
        {
            if (!node.IsRunning)
                continue;

            kahunaRoutes[node.Endpoint] = node.Node!.Kahuna;
            raftRoutes[node.Endpoint] = node.Node.Raft;
        }

        interNode.SetNodes(kahunaRoutes);
        RaftTransport.SetNodes(raftRoutes);
    }

    /// <summary>
    /// The state of the cluster as text, for comparing two runs of one plan: for each node its lifecycle state, for
    /// each partition its log, term and leadership, and a digest of its store.
    /// </summary>
    public string Fingerprint()
    {
        StringBuilder text = new();
        int[] partitionIds = PartitionIds();

        foreach (KahunaSimulationNode node in nodes)
        {
            text.Append("node ").Append(node.Index).Append(' ').Append(node.State);

            foreach (int partitionId in partitionIds)
            {
                bool leads = false;

                if (node.IsRunning)
                {
                    try
                    {
                        ValueTask<bool> quick = node.Raft!.AmILeaderQuick(partitionId);
                        leads = quick.IsCompletedSuccessfully && quick.Result;
                    }
                    catch (Exception ex) when (ex is RaftException or PartitionNotHostedException or ObjectDisposedException)
                    {
                        // Not hosted here, or not joined yet.
                    }
                }

                text.Append(" p").Append(partitionId)
                    .Append(":log=").Append(node.Wal.GetMaxLog(partitionId))
                    .Append(",term=").Append(node.Wal.GetCurrentTerm(partitionId))
                    .Append(leads ? ",leader" : string.Empty);
            }

            text.Append(" store=").Append(StoreDigest(node)).AppendLine();
        }

        return text.ToString();
    }

    /// <summary>A digest of every key, revision, state and value in a node's written store.</summary>
    internal static string StoreDigest(KahunaSimulationNode node)
    {
        IPersistenceBackend? backend = node.Storage.Backend?.Written;

        if (backend is null)
            return "closed";

        ulong digest = 14695981039346656037UL;
        string? cursor = null;
        int count = 0;

        do
        {
            KeyValueScanPage page = backend.ScanKeyValues(cursor, 512);

            foreach ((string key, ReadOnlyKeyValueEntry entry) in page.Items)
            {
                digest = Mix(digest, (long)System.IO.Hashing.XxHash3.HashToUInt64(Encoding.UTF8.GetBytes(key)));
                digest = Mix(digest, entry.Revision);
                digest = Mix(digest, (long)entry.State);
                digest = Mix(digest, entry.Value is null ? 0 : (long)System.IO.Hashing.XxHash3.HashToUInt64(entry.Value));
                count++;
            }

            cursor = page.NextCursor;
        }
        while (cursor is not null);

        return $"{count}:{digest:x16}";

        static ulong Mix(ulong hash, long value) => (hash ^ (ulong)value) * 1099511628211UL;
    }

    /// <summary>A short description of every node and of the wire, for a failure message.</summary>
    public string DescribeState()
    {
        StringBuilder text = new();
        int[] partitionIds = PartitionIds();
        text.Append("Raft messages pending: ").Append(RaftTransport.PendingCount)
            .Append("; inter-node calls held: ").Append(CallGate.Held.Count)
            .Append("; virtual delays pending: ").Append(Clock.PendingDelayCount).Append(". ");

        foreach (KahunaSimulationNode node in nodes)
        {
            text.Append("Node ").Append(node.Index).Append(' ').Append(node.State);

            if (node.Paused)
                text.Append(" paused");

            if (node.IsRunning)
            {
                text.Append(" leads [");

                foreach (int partitionId in partitionIds)
                {
                    try
                    {
                        ValueTask<bool> quick = node.Raft!.AmILeaderQuick(partitionId);
                        if (quick.IsCompletedSuccessfully && quick.Result)
                            text.Append(partitionId).Append(' ');
                    }
                    catch (Exception ex) when (ex is RaftException or PartitionNotHostedException or ObjectDisposedException)
                    {
                        // Not hosted, or not joined yet.
                    }
                }

                text.Append("] commit [");

                foreach (int partitionId in partitionIds)
                    text.Append(partitionId).Append(':').Append(node.Raft!.GetCommitIndex(partitionId)).Append(' ');

                text.Append(']');
            }

            text.Append("; ");
        }

        return text.ToString();
    }

    private int CheckIndex(int index)
    {
        ArgumentOutOfRangeException.ThrowIfNegative(index);
        ArgumentOutOfRangeException.ThrowIfGreaterThanOrEqual(index, nodes.Length);
        return index;
    }

    public async ValueTask DisposeAsync()
    {
        if (disposed)
            return;

        RaftInvariants.Violated -= onLibraryViolation;

        // The calls that wait for the harness are released, so no disposal waits for them.
        CallGate.ClearRules();
        CallGate.DeliverAll();

        List<Task> disposals = [];

        foreach (KahunaSimulationNode node in nodes)
        {
            if (node.Disposal is { } pending)
                disposals.Add(pending);

            if (node.IsRunning)
            {
                node.State = SimulationNodeState.Stopped;
                RaftTransport.PartitionNode(node.Endpoint);

                // On the pool, as in StopAsync: the loop below moves the clock for a sync write that waits.
                EmbeddedKahunaNode running = node.Node!;
                disposals.Add(Task.Run(async () => await running.DisposeAsync().ConfigureAwait(false)));
            }
        }

        // The disposals can wait for simulated time, so the clock keeps moving until they end. A disposal that takes
        // longer than sixty simulated seconds is left behind: the run is over.
        Task all = Task.WhenAll(disposals);

        for (int step = 0; step < 2_400 && !all.IsCompleted; step++)
        {
            Clock.AdvanceBy(options.StepMilliseconds);
            await RaftTransport.DeliverAll().ConfigureAwait(false);
            CallGate.DeliverAll();
            await Task.Delay(1).ConfigureAwait(false);
        }

        if (all.IsCompleted)
            await all.ConfigureAwait(false);

        disposed = true;

        foreach (KahunaSimulationNode node in nodes)
        {
            node.Wal.DisposeStore();
            node.Storage.Dispose();
            node.Dispose();
        }

        stepGate.Dispose();

        try
        {
            if (Directory.Exists(storageRoot))
                Directory.Delete(storageRoot, recursive: true);
        }
        catch (IOException)
        {
            // A disposal left behind can still hold a file. The directory is in the temporary folder.
        }
        catch (UnauthorizedAccessException)
        {
            // As above.
        }
    }
}
