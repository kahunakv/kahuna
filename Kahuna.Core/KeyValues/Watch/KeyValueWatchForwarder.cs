using Kommander;
using Kommander.System;
using Kommander.Time;

using Kahuna.Server.Communication.Internode;
using Kahuna.Server.KeyValues.Logging;
using Kahuna.Server.Time;
using Kahuna.Shared.KeyValue;

namespace Kahuna.Server.KeyValues.Watch;

/// <summary>
/// Opens the parts of a watch whose partitions this node does not host. Each part is a watch on a replica, over some of
/// the partitions, and its frames go into the buffer of the one <see cref="KeyValueWatch"/> that the caller reads.
///
/// <para><b>Placement.</b> The partitions go to the fewest nodes that host them all, picked greedily; for each partition
/// the believed leader comes first, then the voters, then the other replicas. A node that refuses or does not answer is
/// left out for the partitions it was asked for, and they go to their other replicas.</para>
///
/// <para><b>Clock rule.</b> A replica answers with a time at or above every commit it applied before the registration,
/// and this node merges it into its clock before the caller gets the watch. It merges the timestamp of each later frame
/// before the reader can take the frame. A snapshot that the caller takes after the opening, or after an event, is then
/// never below a commit that the watch did not report, or the commit of that event. A timestamp past the clock limit
/// (see <see cref="ReceivedTimestampFence"/>) is refused together with what carried it: the replica is left out at the
/// opening, and an open watch ends.</para>
///
/// <para><b>End.</b> The first part that ends, ends the whole watch, and the end of the watch closes every part.</para>
/// </summary>
internal sealed class KeyValueWatchForwarder
{
    /// <summary>The longest wait for the answer of one replica. The next replica is asked after it.</summary>
    internal static readonly TimeSpan OpenTimeout = TimeSpan.FromSeconds(5);

    private readonly IRaft raft;

    private readonly IInterNodeCommunication transport;

    private readonly NodeClock clock;

    private readonly ILogger<IKahuna> logger;

    public KeyValueWatchForwarder(IRaft raft, IInterNodeCommunication transport, NodeClock clock, ILogger<IKahuna> logger)
    {
        this.raft = raft;
        this.transport = transport;
        this.clock = clock;
        this.logger = logger;
    }

    /// <summary>A partition with no part yet, and the endpoints that can serve it, the preferred one first.</summary>
    private sealed record Unserved(int PartitionId, List<string> Candidates);

    /// <summary>The partitions that one node is asked to serve.</summary>
    private sealed record Placement(string Node, List<int> Partitions);

    /// <summary>
    /// Opens <paramref name="partitions"/> at their replicas and sends their frames to <paramref name="watch"/>.
    /// <see cref="KeyValueResponseType.Get"/> when every partition is open, or when the watch ended meanwhile: its reader
    /// then gets the terminal frame. A refusal leaves parts open; the caller ends the watch, which closes them.
    /// <list type="bullet">
    /// <item><see cref="KeyValueResponseType.MustRetry"/>: a partition has no replica left that serves it now.</item>
    /// <item><see cref="KeyValueResponseType.WatchLimitReached"/>: every replica that was asked has its limit of open
    /// watches.</item>
    /// <item><see cref="KeyValueResponseType.InvalidInput"/> and
    /// <see cref="KeyValueResponseType.WatchUnsupportedOnEphemeral"/>: a replica refused the request for good.</item>
    /// </list>
    /// </summary>
    public async Task<(KeyValueResponseType Type, HLCTimestamp OpenedAt)> OpenAsync(
        KeyValueWatch watch, KeyValueWatchRequest request, IReadOnlyList<int> partitions, CancellationToken cancellationToken)
    {
        List<Unserved> unserved = new(partitions.Count);

        for (int i = 0; i < partitions.Count; i++)
            unserved.Add(new(partitions[i], CandidatesOf(partitions[i])));

        HLCTimestamp openedAt = HLCTimestamp.Zero;
        bool atLimit = false;
        bool otherRefusal = false;

        while (unserved.Count > 0)
        {
            if (Plan(unserved) is not { } plan)
                return (atLimit && !otherRefusal ? KeyValueResponseType.WatchLimitReached : KeyValueResponseType.MustRetry, HLCTimestamp.Zero);

            Task<ForwardedWatchOpening>[] opening = new Task<ForwardedWatchOpening>[plan.Count];

            for (int i = 0; i < opening.Length; i++)
                opening[i] = OpenPartAsync(watch, request, plan[i], cancellationToken);

            ForwardedWatchOpening[] answers = await Task.WhenAll(opening).ConfigureAwait(false);

            if (watch.IsEnded)
                return (KeyValueResponseType.Get, openedAt);

            for (int i = 0; i < answers.Length; i++)
            {
                ForwardedWatchOpening answer = answers[i];

                switch (answer.Type)
                {
                    case KeyValueResponseType.Get:
                        unserved.RemoveAll(partition => plan[i].Partitions.Contains(partition.PartitionId));

                        if (answer.OpenedAt > openedAt)
                            openedAt = answer.OpenedAt;

                        continue;

                    case KeyValueResponseType.InvalidInput:
                    case KeyValueResponseType.WatchUnsupportedOnEphemeral:
                        return (answer.Type, HLCTimestamp.Zero);

                    case KeyValueResponseType.WatchLimitReached:
                        atLimit = true;
                        break;

                    default:
                        otherRefusal = true;
                        break;
                }

                LeaveOut(unserved, plan[i], answer);
            }
        }

        return (KeyValueResponseType.Get, openedAt);
    }

    /// <summary>
    /// The endpoints that can serve <paramref name="partitionId"/>: the believed leader, the voters, then the other
    /// replicas. This node is never one of them: the committed map can name it before it hosts the partition.
    /// </summary>
    private List<string> CandidatesOf(int partitionId)
    {
        string local = raft.GetLocalEndpoint();
        IReadOnlyList<RaftReplica> replicas = raft.GetPartitionReplicas(partitionId);
        List<string> candidates = new(replicas.Count + 1);

        Add(raft.GetPartitionLeaderHint(partitionId));

        for (int i = 0; i < replicas.Count; i++)
        {
            if (replicas[i].Role == RaftReplicaRole.Voter)
                Add(replicas[i].Endpoint);
        }

        for (int i = 0; i < replicas.Count; i++)
        {
            if (replicas[i].Role != RaftReplicaRole.Voter)
                Add(replicas[i].Endpoint);
        }

        return candidates;

        void Add(string? endpoint)
        {
            if (!string.IsNullOrEmpty(endpoint) && !string.Equals(endpoint, local, StringComparison.Ordinal) && !candidates.Contains(endpoint))
                candidates.Add(endpoint);
        }
    }

    /// <summary>
    /// Gives every partition of <paramref name="unserved"/> to one node, with the fewest nodes that a greedy choice
    /// finds: the node that can serve the most partitions takes them all, and the rest are placed the same way. A tie
    /// goes to the node listed first. Null when a partition has no candidate.
    /// </summary>
    private static List<Placement>? Plan(List<Unserved> unserved)
    {
        List<Placement> plan = [];
        List<Unserved> unplaced = [.. unserved];

        while (unplaced.Count > 0)
        {
            Dictionary<string, int> coverage = new(StringComparer.Ordinal);

            foreach (Unserved partition in unplaced)
            {
                if (partition.Candidates.Count == 0)
                    return null;

                foreach (string candidate in partition.Candidates)
                    coverage[candidate] = coverage.GetValueOrDefault(candidate) + 1;
            }

            string best = unplaced[0].Candidates[0];

            foreach (Unserved partition in unplaced)
            {
                foreach (string candidate in partition.Candidates)
                {
                    if (coverage[candidate] > coverage[best])
                        best = candidate;
                }
            }

            List<int> taken = new(coverage[best]);
            List<Unserved> left = [];

            foreach (Unserved partition in unplaced)
            {
                if (partition.Candidates.Contains(best))
                    taken.Add(partition.PartitionId);
                else
                    left.Add(partition);
            }

            plan.Add(new(best, taken));
            unplaced = left;
        }

        return plan;
    }

    /// <summary>
    /// Takes the node of a refused part off the candidates of its partitions. A node that hosts some of them says which
    /// ones, and stays a candidate for those. At least one candidate goes, so the placement always comes to an end.
    /// </summary>
    private static void LeaveOut(List<Unserved> unserved, Placement refused, ForwardedWatchOpening answer)
    {
        HashSet<int> hosted = [];

        if (answer.Type == KeyValueResponseType.DoesNotExist)
        {
            foreach (KeyValueWatchRoute route in answer.Routes)
            {
                if (route.HostedHere)
                    hosted.Add(route.PartitionId);
            }

            if (refused.Partitions.TrueForAll(hosted.Contains))
                hosted.Clear();
        }

        foreach (Unserved partition in unserved)
        {
            if (refused.Partitions.Contains(partition.PartitionId) && !hosted.Contains(partition.PartitionId))
                partition.Candidates.Remove(refused.Node);
        }
    }

    /// <summary>
    /// Opens one part. A node that does not answer in <see cref="OpenTimeout"/>, that fails, or whose time this node
    /// cannot merge, counts as a node that answered <see cref="KeyValueResponseType.MustRetry"/>. On every answer but
    /// <see cref="KeyValueResponseType.Get"/> the part is closed, also when the node opens it later.
    /// </summary>
    private async Task<ForwardedWatchOpening> OpenPartAsync(
        KeyValueWatch watch, KeyValueWatchRequest request, Placement placement, CancellationToken cancellationToken)
    {
        Part part = new(this, watch, placement.Node);
        ForwardedWatchOpening opening;

        using (CancellationTokenSource deadline = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken, watch.Lifetime))
        {
            clock.CancelAfter(deadline, OpenTimeout);

            try
            {
                opening = await transport.OpenWatch(
                    placement.Node, request with { AllowRemote = false, Partitions = placement.Partitions }, part, deadline.Token).ConfigureAwait(false);
            }
            catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
            {
                part.Close();
                throw;
            }
            catch (Exception ex) when (ex is not OutOfMemoryException)
            {
                // The deadline passed, the watch ended, or the transport failed: this replica does not serve the part.
                if (!watch.IsEnded)
                    logger.LogForwardedWatchNotOpened(placement.Node, placement.Partitions.Count, ex.GetType().Name, ex.Message);

                opening = ForwardedWatchOpening.Refused(KeyValueResponseType.MustRetry);
            }
        }

        // Without the time of the replica, a clock of this node can be below a commit that the watch never reports.
        if (opening.Type == KeyValueResponseType.Get && (opening.OpenedAt.L == 0 || !TryMerge(opening.OpenedAt, placement.Node)))
            opening = ForwardedWatchOpening.Refused(KeyValueResponseType.MustRetry);

        if (opening.Type == KeyValueResponseType.Get)
            part.CountAsOpen();
        else
            part.Close();

        return opening;
    }

    /// <summary>Brings the clock of this node to <paramref name="timestamp"/>, which <paramref name="node"/> sent. False
    /// when it is past the clock limit. The common case, a clock that is past it already, costs one volatile read.</summary>
    private bool TryMerge(HLCTimestamp timestamp, string node) =>
        timestamp.L < raft.HybridLogicalClock.CurrentL
        || ReceivedTimestampFence.TryMerge(raft, logger, timestamp, ReceivedTimestampFence.WatchFrame, "a watch on " + node, out _);

    /// <summary>One part of a watch: the frames of one node, on their way into the buffer of the watch.</summary>
    private sealed class Part : IKeyValueWatchSink
    {
        private readonly KeyValueWatchForwarder forwarder;

        private readonly KeyValueWatch watch;

        private readonly string node;

        // Cancelled by the end of the watch, or by Close for a part that did not open. Never disposed: a transport can
        // still read the token of a part that is closed.
        private readonly CancellationTokenSource closed;

        public Part(KeyValueWatchForwarder forwarder, KeyValueWatch watch, string node)
        {
            this.forwarder = forwarder;
            this.watch = watch;
            this.node = node;
            closed = CancellationTokenSource.CreateLinkedTokenSource(watch.Lifetime);
        }

        public CancellationToken Closed => closed.Token;

        public void Close() => closed.Cancel();

        /// <summary>Counts the part in the node's gauge until it closes.</summary>
        public void CountAsOpen()
        {
            KeyValueWatchMetrics.ForwardedParts.Add(1);
            closed.Token.Register(static () => KeyValueWatchMetrics.ForwardedParts.Add(-1));
        }

        public bool Deliver(KeyValueWatchFrame frame) =>
            !closed.IsCancellationRequested && TryMergeTimestampOf(frame) && watch.DeliverForwarded(frame);

        public async ValueTask<bool> DeliverAsync(KeyValueWatchFrame frame, CancellationToken cancellationToken) =>
            !closed.IsCancellationRequested && TryMergeTimestampOf(frame)
            && await watch.DeliverForwardedAsync(frame, cancellationToken).ConfigureAwait(false);

        // The commit timestamp of an event, or the watermark of a progress frame. Refused, it ends the watch: the reader
        // would get an event that is above the clock of its own node.
        private bool TryMergeTimestampOf(KeyValueWatchFrame frame)
        {
            HLCTimestamp timestamp = frame.Event?.CommitTimestamp ?? (frame.Type == KeyValueWatchFrameType.Progress ? frame.Timestamp : HLCTimestamp.Zero);

            if (timestamp.L == 0 || forwarder.TryMerge(timestamp, node))
                return true;

            watch.End(KeyValueWatchFrame.ForLagged(frame.PartitionId, KeyValueWatchLagReason.Disconnected, HLCTimestamp.Zero));
            return false;
        }
    }
}
