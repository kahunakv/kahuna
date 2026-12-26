using System.Collections.Concurrent;

using Kommander;
using Kommander.System;

using Kahuna.Server.Communication.Internode;
using Kahuna.Server.KeyValues.Transactions;
using Kahuna.Server.Time;

namespace Kahuna.Server.KeyValues.Writes;

/// <summary>
/// Decides, for a coordinator, whether every replica of the partitions of a transaction applies a staged round. A
/// replica of an older build reads a staged record as an undecided one and installs a staged prepare with no
/// judgement, so its state would differ from the state of the other replicas. A commit therefore takes one round only
/// while each replica of each participant confirmed that it applies the staged state.
///
/// <para><b>State.</b> One verdict for each replica endpoint, and the replica set of each partition as this node knows
/// it. The commit path reads both with no wait and no call. A replica with no verdict, or with an old one, is asked in
/// the background, and the commit takes two rounds until the answer is there.</para>
///
/// <para>A verdict belongs to the members that the cluster had when the replica was asked. After a change of the
/// members another node can answer at the same address, so an earlier verdict is no confirmation, and neither is an
/// answer that was on its way during the change. A confirmation also ends by age: with no commits nothing asks again,
/// and the first commit after a long pause takes two rounds.</para>
///
/// <para><b>Limits.</b> The guard controls the commits from the moment of its verdict. It does not see a node of an
/// older build that joins later, or that starts again on an older build, between two asks. The rule that every node
/// runs a build that applies the staged state before the option is on stays.</para>
/// </summary>
internal sealed class StagedCommitPeerGuard : IDisposable
{
    /// <summary>What a node adds to its applied log types when it applies the staged state of a record and of a
    /// prepare. It is not a log type: both travel in the entries of the types that carry records and prepares.</summary>
    internal const string Capability = "stagedcommit";

    private static readonly IReadOnlyList<string> AppliedLogTypesWithCapability = [.. OnePhaseBundlePeerGuard.AppliedLogTypes, Capability];

    /// <summary>What a node answers when another node asks which log types it applies. The staged state is judged
    /// against the committed-head ledger, so a node confirms it only while it validates at apply time.</summary>
    internal static IReadOnlyList<string> AnswerOf(bool applyTimeValidation) =>
        applyTimeValidation ? AppliedLogTypesWithCapability : OnePhaseBundlePeerGuard.AppliedLogTypes;

    /// <summary>The bound on one ask of one replica.</summary>
    private static readonly TimeSpan AskTimeout = TimeSpan.FromSeconds(2);

    private readonly IRaft raft;

    private readonly IInterNodeCommunication transport;

    private readonly ILogger<IKahuna> logger;

    private readonly NodeClock clock;

    private readonly bool enabled;

    // Every replica runs in this process, on this build.
    private readonly bool singleProcessGroup;

    private readonly long retryMs;

    private readonly long refreshMs;

    // The most time that a confirmation counts while no later ask replaced it.
    private readonly long expiryMs;

    private readonly CancellationTokenSource stopping = new();

    private readonly ConcurrentDictionary<string, ReplicaState> replicas = new(StringComparer.Ordinal);

    private readonly ConcurrentDictionary<int, ReplicaSet> partitions = new();

    // Moves on each change of the partition map or of the members, so an older replica set is not used.
    private long replicaStamp;

    // Moves on each change of the members, so a verdict of the node that had an address before is not used. A change of
    // the partition map moves replicas between the same nodes and keeps the verdicts.
    private long memberStamp;

    private long asks;

    /// <summary>One verdict. Replaced as a whole, so a reader never sees the fields of two verdicts.</summary>
    /// <param name="MemberStamp">The member stamp from before the question was sent.</param>
    private sealed record Verdict(bool Confirmed, long CheckedAtMs, long MemberStamp);

    private sealed class ReplicaState
    {
        public Verdict? Verdict;

        // 1 while an ask runs.
        public int Asking;

        // 1 after the first refusal was logged. A confirmation clears it.
        public int Logged;
    }

    private sealed record ReplicaSet(long Stamp, long ReadAtMs, string[] Endpoints);

    internal StagedCommitPeerGuard(
        IRaft raft,
        IInterNodeCommunication transport,
        ILogger<IKahuna> logger,
        NodeClock clock,
        bool enabled,
        bool singleProcessGroup = false,
        TimeSpan? retryInterval = null,
        TimeSpan? refreshInterval = null)
    {
        this.raft = raft;
        this.transport = transport;
        this.logger = logger;
        this.clock = clock;
        this.enabled = enabled;
        this.singleProcessGroup = singleProcessGroup;
        retryMs = (long)(retryInterval ?? OnePhaseBundlePeerGuard.DefaultRetryInterval).TotalMilliseconds;
        refreshMs = (long)(refreshInterval ?? OnePhaseBundlePeerGuard.DefaultRefreshInterval).TotalMilliseconds;
        expiryMs = refreshMs * 10;

        if (enabled)
        {
            raft.OnPartitionMapChanged += OnPartitionMapChanged;
            raft.OnMembershipChanged += OnMembershipChanged;
        }
    }

    /// <summary>The asks of a replica that this node made.</summary>
    internal long Asks => Interlocked.Read(ref asks);

    /// <summary>
    /// Whether every replica of the partitions of <paramref name="groups"/> confirmed that it applies a staged round.
    /// Reads the verdicts only. Each replica with no verdict or with an old one is asked in the background.
    /// </summary>
    internal bool ConfirmedFor(IReadOnlyList<DurablePartitionPrepare> groups)
    {
        if (!enabled)
            return false;

        if (singleProcessGroup)
            return true;

        long now = clock.TickCount64;
        bool confirmed = true;

        for (int i = 0; i < groups.Count; i++)
        {
            foreach (string endpoint in ReplicasOf(groups[i].PartitionId, now))
            {
                // Every replica is looked at, so the first commit asks all of them.
                if (!IsConfirmed(endpoint, now))
                    confirmed = false;
            }
        }

        return confirmed;
    }

    private bool IsConfirmed(string endpoint, long now)
    {
        ReplicaState state = replicas.GetOrAdd(endpoint, static _ => new ReplicaState());
        Verdict? verdict = Volatile.Read(ref state.Verdict);

        if (verdict is null || verdict.MemberStamp != Volatile.Read(ref memberStamp))
        {
            StartAsk(endpoint, state);
            return false;
        }

        long age = now - verdict.CheckedAtMs;

        if (age >= (verdict.Confirmed ? refreshMs : retryMs))
            StartAsk(endpoint, state);

        return verdict.Confirmed && age < expiryMs;
    }

    private void StartAsk(string endpoint, ReplicaState state)
    {
        if (stopping.IsCancellationRequested || Interlocked.CompareExchange(ref state.Asking, 1, 0) != 0)
            return;

        // The stamp before the question is sent: a change of the members during the ask leaves the verdict old.
        _ = AskAsync(endpoint, state, Volatile.Read(ref memberStamp));
    }

    private async Task AskAsync(string endpoint, ReplicaState state, long askedAtMemberStamp)
    {
        bool confirmed = false;

        try
        {
            Interlocked.Increment(ref asks);

            using CancellationTokenSource timeout = CancellationTokenSource.CreateLinkedTokenSource(stopping.Token);
            clock.CancelAfter(timeout, AskTimeout);

            IReadOnlyList<string>? types = await transport.GetAppliedLogTypes(endpoint, timeout.Token).ConfigureAwait(false);
            confirmed = types is not null && types.Contains(Capability);

            if (confirmed)
                Volatile.Write(ref state.Logged, 0);
            else if (Interlocked.Exchange(ref state.Logged, 1) == 0)
                logger.LogWarning(
                    "Replica {Replica} {Answer}; the commits with a participant there take two rounds until it confirms the staged commit",
                    endpoint, types is null ? "did not say whether it applies a staged commit" : "does not apply a staged commit");
        }
        catch (Exception ex) when (ex is not OutOfMemoryException)
        {
            if (!stopping.IsCancellationRequested && Interlocked.Exchange(ref state.Logged, 1) == 0)
                logger.LogWarning(ex, "Could not ask replica {Replica} whether it applies a staged commit; the commits with a participant there take two rounds", endpoint);
        }
        finally
        {
            Volatile.Write(ref state.Verdict, new Verdict(confirmed, clock.TickCount64, askedAtMemberStamp));
            Volatile.Write(ref state.Asking, 0);
        }
    }

    /// <summary>The endpoints of the voters and learners of <paramref name="partitionId"/> other than this node. A
    /// partition with no replica set of its own is on every node, so its replicas are the nodes this node knows and the
    /// members of the roster that apply entries.</summary>
    private string[] ReplicasOf(int partitionId, long now)
    {
        // The stamp before the replica set is read: a change during the read leaves the set old.
        long stamp = Volatile.Read(ref replicaStamp);

        if (partitions.TryGetValue(partitionId, out ReplicaSet? known) && known.Stamp == stamp && now - known.ReadAtMs < refreshMs)
            return known.Endpoints;

        HashSet<string> endpoints = new(StringComparer.Ordinal);

        IReadOnlyList<RaftReplica> placed = raft.GetPartitionReplicas(partitionId);
        if (placed.Count > 0)
        {
            foreach (RaftReplica replica in placed)
                endpoints.Add(replica.Endpoint);
        }
        else
        {
            foreach (RaftNode node in raft.GetNodes())
                endpoints.Add(node.Endpoint);

            foreach (ClusterMember member in raft.GetMembership().Members)
                endpoints.Add(member.Endpoint);
        }

        endpoints.Remove(raft.GetLocalEndpoint());
        endpoints.Remove(string.Empty);

        string[] read = [.. endpoints];
        partitions[partitionId] = new ReplicaSet(stamp, now, read);
        return read;
    }

    private void OnPartitionMapChanged(IReadOnlyList<RaftPartitionRange> map) => Interlocked.Increment(ref replicaStamp);

    private void OnMembershipChanged(ClusterMembership membership)
    {
        Interlocked.Increment(ref memberStamp);
        Interlocked.Increment(ref replicaStamp);
    }

    public void Dispose()
    {
        if (enabled)
        {
            raft.OnPartitionMapChanged -= OnPartitionMapChanged;
            raft.OnMembershipChanged -= OnMembershipChanged;
        }

        stopping.Cancel();
        stopping.Dispose();
    }
}
