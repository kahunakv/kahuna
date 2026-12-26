using System.Security.Cryptography;
using System.Text;
using Kahuna.Server.KeyValues;
using Kahuna.Server.KeyValues.Data;
using Kahuna.Server.KeyValues.Transactions;
using Kahuna.Server.KeyValues.Transactions.Data;
using Kahuna.Server.Replication;
using Kahuna.Shared.KeyValue;
using Kommander;
using Kommander.Data;
using Kommander.Time;
using Microsoft.Extensions.Logging;

namespace Kahuna.Server.Tests;

/// <summary>
/// A replica whose apply stream dropped committed entries — the shape of a snapshot install that raised the
/// apply cursor without delivering the entries below it — must not keep serving the partition once the
/// fingerprint comparison indicts it. Detection alone left the short replica leading in every fault soak that
/// found this shape; these tests pin the containment that follows it: a short leader hands leadership to the
/// fuller peer and refuses to serve from its own projection, a short follower gates itself at the leader change
/// and relinquishes at once if elected, a whole-partition install lifts the gate, and a record-less prepared
/// intent the peers have settled is recognised as this replica's divergence instead of a permanent hold.
/// </summary>
[Collection("MaterializationMissMetrics")]
public sealed class TestApplyDivergenceContainment : BaseCluster
{
    private const int Nodes = 3;

    private const int Partitions = 4;

    private const int Partition = 1;

    private readonly ILogger<IRaft> raftLogger;

    private readonly ILogger<IKahuna> kahunaLogger;

    private readonly ITestOutputHelper output;

    public TestApplyDivergenceContainment(ITestOutputHelper outputHelper)
    {
        output = outputHelper;
        ILoggerFactory loggerFactory = TestLogFactory.Create(outputHelper);
        raftLogger = loggerFactory.CreateLogger<IRaft>();
        kahunaLogger = loggerFactory.CreateLogger<IKahuna>();
    }

    private static string EndpointOf(int index) => $"localhost:{8001 + index}";

    private static async Task<int> LeaderIndexOf(int partition, IRaft[] rafts, CancellationToken ct)
    {
        int index = -1;
        await WaitUntilAsync(async () =>
        {
            for (int i = 0; i < rafts.Length; i++)
            {
                if (!await rafts[i].AmILeaderIfHosted(partition, ct))
                    continue;

                index = i;
                return true;
            }

            return false;
        }, timeoutMs: 30_000);

        return index;
    }

    private static string[] KeysOnPartition(KahunaManager probe, int partition, string tag, int count)
    {
        List<string> keys = new(count);
        string random = Guid.NewGuid().ToString("N")[..8];

        for (int i = 0; keys.Count < count && i < 65_536; i++)
        {
            string candidate = $"{tag}{i}{random}/k";
            if (probe.KeyValues.LocateDurablePartition(candidate).PartitionId == partition)
                keys.Add(candidate);
        }

        Assert.Equal(count, keys.Count);
        return [.. keys];
    }

    /// <summary>Commits one durable interactive transaction writing <paramref name="key"/>; returns its transaction id.</summary>
    private static async Task<HLCTimestamp> CommitKey(KahunaManager session, string key, string value, CancellationToken ct, int timeoutMs = 30_000)
    {
        (KeyValueResponseType startType, TransactionHandle handle) = await RetryOnMustRetryAsync(
            () => session.LocateAndStartTransaction(
                new KeyValueTransactionOptions
                {
                    CoordinatorKey = key,
                    Locking = KeyValueTransactionLocking.Pessimistic,
                    AsyncRelease = true,
                    Timeout = timeoutMs
                }, ct),
            r => r.Item1);
        Assert.Equal(KeyValueResponseType.Set, startType);

        (KeyValueResponseType setType, _, _) = await RetryOnMustRetryAsync(
            () => session.LocateAndTrySetKeyValue(
                handle.TransactionId, key, Encoding.UTF8.GetBytes(value), null, -1, KeyValueFlags.None, 0, KeyValueDurability.Persistent, ct,
                coordinatorKey: handle.CoordinatorKey, operationId: TransactionOperationId.NewRandom()),
            r => r.Type);
        Assert.Equal(KeyValueResponseType.Set, setType);

        (KeyValueResponseType commitType, _) = await RetryOnMustRetryAsync(
            () => session.LocateAndCommitTransaction(handle, ct), r => r.Type);
        Assert.Equal(KeyValueResponseType.Committed, commitType);

        return handle.TransactionId;
    }

    /// <summary>
    /// The node's fingerprint for the partition, or null when the consistent read kept racing applies (the
    /// node answers MustRetry): a "not yet" for the polling callers, never a failure.
    /// </summary>
    private static async Task<KeyValueApplyFingerprint?> FingerprintOf(KahunaManager node, CancellationToken ct)
    {
        (KeyValueResponseType type, KeyValueApplyFingerprint fingerprint) = await node.GetPartitionApplyFingerprint(Partition, ct);
        Assert.NotEqual(KeyValueResponseType.DoesNotExist, type);
        return type == KeyValueResponseType.Get ? fingerprint : null;
    }

    /// <summary>Waits until every replica reports the same fingerprint for the partition and at least <paramref name="minHeads"/> heads.</summary>
    private static async Task WaitForAgreement(KahunaManager[] managers, long minHeads, CancellationToken ct)
    {
        await WaitUntilAsync(async () =>
        {
            KeyValueApplyFingerprint? first = await FingerprintOf(managers[0], ct);
            if (first is null || first.Value.CommittedHeads < minHeads)
                return false;

            for (int i = 1; i < managers.Length; i++)
            {
                KeyValueApplyFingerprint? other = await FingerprintOf(managers[i], ct);
                if (other != first)
                    return false;
            }

            return true;
        }, timeoutMs: 30_000);
    }

    /// <summary>Waits until the partition's commit index stops moving on <paramref name="raft"/>.</summary>
    private static async Task WaitForStableCommitIndex(IRaft raft, CancellationToken ct)
    {
        long previous = -1;
        await WaitUntilAsync(async () =>
        {
            long current = raft.GetCommitIndex(Partition);
            await Task.Delay(200, ct);
            bool stable = current == previous && current == raft.GetCommitIndex(Partition);
            previous = current;
            return stable;
        }, timeoutMs: 30_000);
    }

    private static async Task<byte[]> ExportPartitionState(KahunaManager leader, long upToIndex, CancellationToken ct)
    {
        await using Stream stream = await leader.KeyValues.PartitionStateTransfer.ExportPartitionState(Partition, upToIndex, ct);
        using MemoryStream buffer = new();
        await stream.CopyToAsync(buffer, ct);
        return buffer.ToArray();
    }

    /// <summary>
    /// Makes replica <paramref name="short"/> drop every committed entry of the partition while the log grows by
    /// <paramref name="count"/> committed keys, then lifts the drop. Afterwards the replica reports the same applied
    /// kv log id as its peers with fewer committed heads: the apply-cursor-raised-without-delivery shape.
    /// </summary>
    private static async Task<string[]> DivergeReplica(KahunaManager[] managers, int leader, int @short, int count, CancellationToken ct)
    {
        string[] keys = KeysOnPartition(managers[0], Partition, "div", count);

        managers[@short].KeyValues.ReplicationDispatcher.ApplySkipForTesting = (partition, _) => partition == Partition;

        try
        {
            foreach (string key in keys)
                await CommitKey(managers[leader], key, "v", ct);

            // The short replica must sit at the peers' applied log id with fewer heads before the drop is lifted,
            // or the entries applied after the lift would close part of the gap.
            KahunaManager shortNode = managers[@short];
            KahunaManager leaderNode = managers[leader];
            await WaitUntilAsync(async () =>
            {
                KeyValueApplyFingerprint? a = await FingerprintOf(leaderNode, ct);
                KeyValueApplyFingerprint? b = await FingerprintOf(shortNode, ct);
                return a is not null && b is not null
                    && a.Value.AppliedLogId == b.Value.AppliedLogId && b.Value.CommittedHeads < a.Value.CommittedHeads
                    && a.Value.LiveIntents == 0 && b.Value.LiveIntents == 0;
            }, timeoutMs: 30_000);
        }
        finally
        {
            managers[@short].KeyValues.ReplicationDispatcher.ApplySkipForTesting = null;
        }

        return keys;
    }

    private static async Task WaitUntilNotLeading(IRaft raft, CancellationToken ct) =>
        await WaitUntilAsync(async () => !await raft.AmILeaderIfHosted(Partition, ct), timeoutMs: 30_000);

    /// <summary>
    /// Judges the status of a transfer to a replica that containment deposes as soon as it leads. The status is
    /// the old leader's view of who leads once the handover settles, sampled on a poll. The replica can be
    /// promoted, proven incomplete and replaced by the peer it relinquishes to inside one poll interval, and the
    /// old leader then names that successor: <see cref="RaftOperationStatus.LeaderAlreadyElected"/>. Only a
    /// refusal, where nothing was handed over, fails here. That the replica did lead is proven by what its
    /// promotion leaves behind (the gate, the stale-hold count), which each caller waits for.
    /// </summary>
    private static void AssertHandedOverToAReplicaThatRelinquishes(RaftOperationStatus transfer) =>
        Assert.True(
            transfer is RaftOperationStatus.Success or RaftOperationStatus.Pending or RaftOperationStatus.LeaderAlreadyElected,
            $"transfer to the short replica: {transfer}");

    [Fact]
    public async Task ShortLeader_RelinquishesToTheFullerPeer_RefusesToServe_AndIsRepairedByAnInstall()
    {
        CancellationToken ct = TestContext.Current.CancellationToken;

        (IRaft[] rafts, IKahuna[] kahunas) = await AssembleCluster(Nodes, "memory", Partitions, raftLogger, kahunaLogger);
        KahunaManager[] managers = [.. kahunas.Cast<KahunaManager>()];

        using MetricCapture metrics = new("action",
            "kahuna.keyvalues.apply_divergence_detected",
            "kahuna.keyvalues.apply_divergence_contained",
            "kahuna.keyvalues.apply_divergence_repaired");

        try
        {
            int leader = await LeaderIndexOf(Partition, rafts, ct);
            int @short = (leader + 1) % Nodes;

            string[] warm = KeysOnPartition(managers[0], Partition, "warm", 4);
            foreach (string key in warm)
                await CommitKey(managers[leader], key, "w", ct);
            await WaitForAgreement(managers, warm.Length, ct);

            string[] dropped = await DivergeReplica(managers, leader, @short, 4, ct);

            KeyValueApplyFingerprint? before = await FingerprintOf(managers[@short], ct);
            output.WriteLine($"short replica {EndpointOf(@short)} at applied {before?.AppliedLogId} holds {before?.CommittedHeads} heads");

            // Promote the short replica: the leader-change comparison indicts it as leader.
            double detectedBefore = metrics.Total("kahuna.keyvalues.apply_divergence_detected");
            RaftOperationStatus transfer = await rafts[leader].TransferLeadershipAsync(Partition, EndpointOf(@short), ct);
            AssertHandedOverToAReplicaThatRelinquishes(transfer);

            // (a) It relinquishes within a bounded time, to a peer, and stays gated.
            await WaitUntilAsync(() => managers[@short].KeyValues.DivergenceContainment.IsGated(Partition), timeoutMs: 40_000);
            await WaitUntilNotLeading(rafts[@short], ct);
            int successor = await LeaderIndexOf(Partition, rafts, ct);
            Assert.NotEqual(@short, successor);

            await WaitUntilAsync(() => metrics.Total("kahuna.keyvalues.apply_divergence_detected") > detectedBefore, timeoutMs: 15_000);
            Assert.True(metrics.Total("kahuna.keyvalues.apply_divergence_contained", "gated") >= 1);
            await WaitUntilAsync(() =>
                metrics.Total("kahuna.keyvalues.apply_divergence_contained", "transferred")
                + metrics.Total("kahuna.keyvalues.apply_divergence_contained", "stepped_down") >= 1, timeoutMs: 15_000);

            // (d) No read is served from the short projection: the non-locating local reads (the inter-node batch
            // path lands there without passing the locator) refuse the keys, and through the gated node's locating
            // path the dropped keys are answered by the successor with the value it holds.
            foreach (string key in dropped)
            {
                (KeyValueResponseType localType, ReadOnlyKeyValueEntry? local) = await managers[@short].TryGetValue(
                    HLCTimestamp.Zero, key, -1, HLCTimestamp.Zero, KeyValueDurability.Persistent);
                Assert.Equal(KeyValueResponseType.MustRetry, localType);
                Assert.Null(local);

                List<(KeyValueResponseType, string, KeyValueDurability, ReadOnlyKeyValueEntry?)> batch = await managers[@short].TryGetManyValues(
                    HLCTimestamp.Zero, HLCTimestamp.Zero, [(key, -1L, KeyValueDurability.Persistent)]);
                (KeyValueResponseType batchType, _, _, _) = Assert.Single(batch);
                Assert.Equal(KeyValueResponseType.MustRetry, batchType);

                (KeyValueResponseType routedType, ReadOnlyKeyValueEntry? routed) = await RetryOnMustRetryAsync(
                    () => managers[@short].LocateAndTryGetValue(HLCTimestamp.Zero, key, -1, HLCTimestamp.Zero, KeyValueDurability.Persistent, ct).AsTask(),
                    r => r.Item1);
                Assert.Equal(KeyValueResponseType.Get, routedType);
                Assert.Equal("v", Encoding.UTF8.GetString(routed!.Value!));
            }

            // While gated the replica withholds its candidacy, so it cannot be handed the partition or win a term
            // from the incomplete projection; a transfer aimed at it is refused on its side.
            Assert.True(rafts[@short].IsCandidacyWithheld(Partition), "the gated replica did not withhold its candidacy");

            // (b) It asks the leader to re-seed it and the install lifts the gate: Kommander holds its applies,
            // the leader takes a fresh checkpoint, the forced snapshot installs over the log it already holds.
            double repairedBefore = metrics.Total("kahuna.keyvalues.apply_divergence_repaired");
            await WaitUntilAsync(() => !managers[@short].KeyValues.DivergenceContainment.IsGated(Partition), timeoutMs: 60_000);
            Assert.True(metrics.Total("kahuna.keyvalues.apply_divergence_repaired") > repairedBefore);
            Assert.True(metrics.Total("kahuna.keyvalues.apply_divergence_contained", "reseed_requested") >= 1);
            Assert.False(rafts[@short].IsCandidacyWithheld(Partition), "the repaired replica did not release its candidacy");

            // (c) ... and the re-seeded replica's fingerprint equals its peers'. The install marks the replica
            // applied through the checkpoint entry, which peers never see delivered, so the applied ids line up
            // at the next committed entry.
            successor = await LeaderIndexOf(Partition, rafts, ct);
            string[] after = KeysOnPartition(managers[0], Partition, "after", 1);
            await CommitKey(managers[successor], after[0], "a", ct);
            await WaitForAgreement(managers, warm.Length + dropped.Length + after.Length, ct);

            // The repaired replica can lead again and serve the keys it once dropped.
            transfer = await rafts[successor].TransferLeadershipAsync(Partition, EndpointOf(@short), ct);
            Assert.True(transfer is RaftOperationStatus.Success or RaftOperationStatus.Pending, $"transfer to the repaired replica: {transfer}");
            await WaitUntilAsync(async () => await rafts[@short].AmILeaderIfHosted(Partition, ct), timeoutMs: 30_000);

            await Task.Delay(TimeSpan.FromMilliseconds(500), ct);
            Assert.False(managers[@short].KeyValues.DivergenceContainment.IsGated(Partition));
            Assert.True(await rafts[@short].AmILeaderIfHosted(Partition, ct), "the repaired replica did not keep the leadership it was handed");

            foreach (string key in dropped)
            {
                (KeyValueResponseType type, ReadOnlyKeyValueEntry? entry) = await RetryOnMustRetryAsync(
                    () => managers[@short].LocateAndTryGetValue(HLCTimestamp.Zero, key, -1, HLCTimestamp.Zero, KeyValueDurability.Persistent, ct).AsTask(),
                    r => r.Item1);
                Assert.Equal(KeyValueResponseType.Get, type);
                Assert.Equal("v", Encoding.UTF8.GetString(entry!.Value!));
            }
        }
        finally
        {
            foreach (KahunaManager manager in managers)
                manager.KeyValues.ReplicationDispatcher.ApplySkipForTesting = null;

            await LeaveCluster(rafts[0], rafts[1], rafts[2]);
        }
    }

    [Fact]
    public async Task ShortFollower_GatesItselfAtTheLeaderChange_AndRelinquishesIfElected()
    {
        CancellationToken ct = TestContext.Current.CancellationToken;

        (IRaft[] rafts, IKahuna[] kahunas) = await AssembleCluster(Nodes, "memory", Partitions, raftLogger, kahunaLogger);
        KahunaManager[] managers = [.. kahunas.Cast<KahunaManager>()];

        using MetricCapture metrics = new("action",
            "kahuna.keyvalues.apply_divergence_detected",
            "kahuna.keyvalues.apply_divergence_contained");

        try
        {
            int leader = await LeaderIndexOf(Partition, rafts, ct);
            int @short = (leader + 1) % Nodes;
            int other = (leader + 2) % Nodes;

            string[] warm = KeysOnPartition(managers[0], Partition, "warm", 4);
            foreach (string key in warm)
                await CommitKey(managers[leader], key, "w", ct);
            await WaitForAgreement(managers, warm.Length, ct);

            await DivergeReplica(managers, leader, @short, 4, ct);

            // A leader change with the short replica still a follower: the leader reports it, and the replica's own
            // comparison gates it. Handing leadership to the third node keeps the short replica a follower for the
            // change itself.
            double detectedBefore = metrics.Total("kahuna.keyvalues.apply_divergence_detected");
            RaftOperationStatus transfer = await rafts[leader].TransferLeadershipAsync(Partition, EndpointOf(other), ct);
            Assert.True(transfer is RaftOperationStatus.Success or RaftOperationStatus.Pending, $"transfer to the complete peer: {transfer}");

            await WaitUntilAsync(() => managers[@short].KeyValues.DivergenceContainment.IsGated(Partition), timeoutMs: 40_000);
            await WaitUntilAsync(() => metrics.Total("kahuna.keyvalues.apply_divergence_detected") > detectedBefore, timeoutMs: 15_000);
            Assert.False(managers[leader].KeyValues.DivergenceContainment.IsGated(Partition));
            Assert.False(managers[other].KeyValues.DivergenceContainment.IsGated(Partition));

            // Not electable meanwhile: its candidacy is withheld and it does not lead.
            Assert.True(rafts[@short].IsCandidacyWithheld(Partition) || !managers[@short].KeyValues.DivergenceContainment.IsGated(Partition));
            Assert.False(await rafts[@short].AmILeaderIfHosted(Partition, ct));

            // Re-seeded: the gate lifts on the install, the candidacy is released, and the fingerprint agrees
            // at the next committed entry (the install marks the replica applied through the checkpoint entry).
            await WaitUntilAsync(() => !managers[@short].KeyValues.DivergenceContainment.IsGated(Partition), timeoutMs: 60_000);
            Assert.False(rafts[@short].IsCandidacyWithheld(Partition));
            int repairedLeader = await LeaderIndexOf(Partition, rafts, ct);
            string[] after = KeysOnPartition(managers[0], Partition, "after", 1);
            await CommitKey(managers[repairedLeader], after[0], "a", ct);
            await WaitForAgreement(managers, warm.Length + 4 + after.Length, ct);

            // Electable again: a transfer to it lands and it keeps the partition.
            int current = await LeaderIndexOf(Partition, rafts, ct);
            transfer = await rafts[current].TransferLeadershipAsync(Partition, EndpointOf(@short), ct);
            Assert.True(transfer is RaftOperationStatus.Success or RaftOperationStatus.Pending, $"transfer to the repaired replica: {transfer}");
            await WaitUntilAsync(async () => await rafts[@short].AmILeaderIfHosted(Partition, ct), timeoutMs: 30_000);
            await Task.Delay(500, ct);
            Assert.True(await rafts[@short].AmILeaderIfHosted(Partition, ct), "the repaired replica did not keep the leadership it was handed");
        }
        finally
        {
            foreach (KahunaManager manager in managers)
                manager.KeyValues.ReplicationDispatcher.ApplySkipForTesting = null;

            await LeaveCluster(rafts[0], rafts[1], rafts[2]);
        }
    }

    /// <summary>
    /// A replica that still holds a prepared intent its peers settled refuses the key's next prepare as held by
    /// another transaction, so the by-reference materialization of that next commit names an intent the replica
    /// never installed: the committed value is missing there, and every later commit of the key builds on it.
    /// The replica must gate at that entry — as a follower, with no leader change to trigger a fingerprint
    /// comparison and long before any hold could age past the retention horizon — withhold its candidacy, and be
    /// repaired by the re-seed it asks for.
    /// </summary>
    [Fact]
    public async Task FollowerMissingACommittedMaterialization_GatesAtThatEntry_AndIsRepairedByAReseed()
    {
        CancellationToken ct = TestContext.Current.CancellationToken;

        (IRaft[] rafts, IKahuna[] kahunas) = await AssembleCluster(
            Nodes, "memory", Partitions, raftLogger, kahunaLogger,
            configureKahuna: config =>
            {
                config.DurableMaterializeByReference = true;
                config.DurableMaterializeOnResolve = false;
            });
        KahunaManager[] managers = [.. kahunas.Cast<KahunaManager>()];

        using MetricCapture metrics = new("action",
            "kahuna.kv.materialization_intent_missing",
            "kahuna.keyvalues.apply_divergence_contained",
            "kahuna.keyvalues.apply_divergence_repaired");

        try
        {
            int leader = await LeaderIndexOf(Partition, rafts, ct);
            int @short = (leader + 1) % Nodes;

            string[] warm = KeysOnPartition(managers[0], Partition, "warm", 2);
            foreach (string key in warm)
                await CommitKey(managers[leader], key, "w", ct);
            await WaitForAgreement(managers, warm.Length, ct);

            // The short replica applies the first commit's prepare and its materialization, and drops the settle:
            // it keeps holding the key for a transaction every peer has finished.
            string hole = KeysOnPartition(managers[0], Partition, "hole", 1)[0];
            managers[@short].KeyValues.ReplicationDispatcher.ApplySkipForTesting = (partition, log) =>
            {
                if (partition != Partition || log.LogType != ReplicationTypes.PreparedIntent)
                    return false;

                foreach (PreparedIntentCommand command in PreparedIntentStore.DecodeDelta(log.LogData!))
                    if (command is PrepareIntentCommand)
                        return false;

                return true;
            };

            await CommitKey(managers[leader], hole, "first", ct);

            KahunaManager shortNode = managers[@short];
            KahunaManager leaderNode = managers[leader];
            await WaitUntilAsync(async () =>
            {
                KeyValueApplyFingerprint? a = await FingerprintOf(leaderNode, ct);
                KeyValueApplyFingerprint? b = await FingerprintOf(shortNode, ct);
                return a is not null && b is not null
                    && a.Value.AppliedLogId == b.Value.AppliedLogId && a.Value.LiveIntents == 0 && b.Value.LiveIntents == 1;
            }, timeoutMs: 30_000);

            managers[@short].KeyValues.ReplicationDispatcher.ApplySkipForTesting = null;

            Assert.NotNull(shortNode.KeyValues.DurablePreparedIntentStore.Get(hole));
            Assert.False(shortNode.KeyValues.DivergenceContainment.IsGated(Partition));
            double missedBefore = metrics.Total("kahuna.kv.materialization_intent_missing");
            double repairedBefore = metrics.Total("kahuna.keyvalues.apply_divergence_repaired");

            // The next commit of the key: the short replica cannot install its prepare, and its by-reference
            // record finds nothing there.
            await CommitKey(managers[leader], hole, "second", ct);

            await WaitUntilAsync(() => shortNode.KeyValues.DivergenceContainment.IsGated(Partition)
                || metrics.Total("kahuna.keyvalues.apply_divergence_repaired") > repairedBefore, timeoutMs: 15_000);
            Assert.True(metrics.Total("kahuna.kv.materialization_intent_missing") > missedBefore, "the short replica did not report the missing value");
            Assert.True(metrics.Total("kahuna.keyvalues.apply_divergence_contained", "gated") >= 1);

            // Nothing but the apply gated it: the partition's leader never changed, and the short replica never led.
            Assert.Equal(leader, await LeaderIndexOf(Partition, rafts, ct));

            // The re-seed replaces the projection: the stale hold is gone, the candidacy is released, and the
            // replica holds the value it was missing.
            await WaitUntilAsync(() => !shortNode.KeyValues.DivergenceContainment.IsGated(Partition), timeoutMs: 60_000);
            Assert.True(metrics.Total("kahuna.keyvalues.apply_divergence_repaired") > repairedBefore);
            Assert.True(metrics.Total("kahuna.keyvalues.apply_divergence_contained", "reseed_requested") >= 1);
            await WaitUntilAsync(() => shortNode.KeyValues.DurablePreparedIntentStore.Get(hole) is null, timeoutMs: 15_000);
            Assert.False(rafts[@short].IsCandidacyWithheld(Partition), "the repaired replica did not release its candidacy");

            RaftOperationStatus transfer = await rafts[leader].TransferLeadershipAsync(Partition, EndpointOf(@short), ct);
            Assert.True(transfer is RaftOperationStatus.Success or RaftOperationStatus.Pending, $"transfer to the repaired replica: {transfer}");
            await WaitUntilAsync(async () => await rafts[@short].AmILeaderIfHosted(Partition, ct), timeoutMs: 30_000);

            (KeyValueResponseType type, ReadOnlyKeyValueEntry? entry) = await RetryOnMustRetryAsync(
                () => shortNode.LocateAndTryGetValue(HLCTimestamp.Zero, hole, -1, HLCTimestamp.Zero, KeyValueDurability.Persistent, ct).AsTask(),
                r => r.Item1);
            Assert.Equal(KeyValueResponseType.Get, type);
            Assert.Equal("second", Encoding.UTF8.GetString(entry!.Value!));
            Assert.False(shortNode.KeyValues.DivergenceContainment.IsGated(Partition));
        }
        finally
        {
            foreach (KahunaManager manager in managers)
                manager.KeyValues.ReplicationDispatcher.ApplySkipForTesting = null;

            await LeaveCluster(rafts[0], rafts[1], rafts[2]);
        }
    }

    /// <summary>
    /// The same miss when a commit settles with a materializing resolve and needs no materialization record. The
    /// replica that refused the prepare installs nothing at the settle: the resolve finds no intent of that
    /// transaction. That resolve is the one entry at which the replica can know that it holds no source for a
    /// committed value, so it must gate there, as it does for a by-reference record, and be repaired by the
    /// re-seed it asks for. Before, this form reported nothing and the replica kept the row one commit behind.
    /// </summary>
    [Fact]
    public async Task FollowerMissingTheValueOfAMaterializingResolve_GatesAtThatEntry_AndIsRepairedByAReseed()
    {
        CancellationToken ct = TestContext.Current.CancellationToken;

        (IRaft[] rafts, IKahuna[] kahunas) = await AssembleCluster(
            Nodes, "memory", Partitions, raftLogger, kahunaLogger,
            configureKahuna: config =>
            {
                config.OnePhaseApplyTimeValidation = true;
                config.DurableMaterializeOnResolve = true;
            });
        KahunaManager[] managers = [.. kahunas.Cast<KahunaManager>()];

        using MetricCapture metrics = new("action",
            "kahuna.kv.materialization_intent_missing",
            "kahuna.keyvalues.apply_divergence_contained",
            "kahuna.keyvalues.apply_divergence_repaired");

        try
        {
            int leader = await LeaderIndexOf(Partition, rafts, ct);
            int @short = (leader + 1) % Nodes;

            string[] warm = KeysOnPartition(managers[0], Partition, "warm", 2);
            foreach (string key in warm)
                await CommitKey(managers[leader], key, "w", ct);
            await WaitForAgreement(managers, warm.Length, ct);

            // The key has a committed value on every replica first, so the short replica holds a durable row of
            // the key that is older than the commit it will miss: a row of the key is not proof by itself.
            string hole = KeysOnPartition(managers[0], Partition, "hole", 1)[0];
            await CommitKey(managers[leader], hole, "zero", ct);
            await WaitForAgreement(managers, warm.Length + 1, ct);

            // The short replica applies the next commit's prepare and drops its settle: it keeps holding the key
            // for a transaction every peer has finished.
            managers[@short].KeyValues.ReplicationDispatcher.ApplySkipForTesting = (partition, log) =>
            {
                if (partition != Partition || log.LogType != ReplicationTypes.PreparedIntent)
                    return false;

                foreach (PreparedIntentCommand command in PreparedIntentStore.DecodeDelta(log.LogData!))
                    if (command is PrepareIntentCommand)
                        return false;

                return true;
            };

            await CommitKey(managers[leader], hole, "first", ct);

            KahunaManager shortNode = managers[@short];
            KahunaManager leaderNode = managers[leader];
            await WaitUntilAsync(async () =>
            {
                KeyValueApplyFingerprint? a = await FingerprintOf(leaderNode, ct);
                KeyValueApplyFingerprint? b = await FingerprintOf(shortNode, ct);
                return a is not null && b is not null
                    && a.Value.AppliedLogId == b.Value.AppliedLogId && a.Value.LiveIntents == 0 && b.Value.LiveIntents == 1;
            }, timeoutMs: 30_000);

            managers[@short].KeyValues.ReplicationDispatcher.ApplySkipForTesting = null;

            Assert.NotNull(shortNode.KeyValues.DurablePreparedIntentStore.Get(hole));
            Assert.False(shortNode.KeyValues.DivergenceContainment.IsGated(Partition));
            double missedBefore = metrics.Total("kahuna.kv.materialization_intent_missing");
            double repairedBefore = metrics.Total("kahuna.keyvalues.apply_divergence_repaired");

            // The next commit of the key: the short replica cannot install its prepare, and the settle's resolve
            // finds no intent of that transaction there.
            await CommitKey(managers[leader], hole, "second", ct);

            await WaitUntilAsync(() => shortNode.KeyValues.DivergenceContainment.IsGated(Partition)
                || metrics.Total("kahuna.keyvalues.apply_divergence_repaired") > repairedBefore, timeoutMs: 15_000);
            Assert.True(metrics.Total("kahuna.kv.materialization_intent_missing") > missedBefore, "the short replica did not report the missing value");
            Assert.True(metrics.Total("kahuna.keyvalues.apply_divergence_contained", "gated") >= 1);

            // Nothing but the apply gated it: the partition's leader never changed, and the short replica never led.
            Assert.Equal(leader, await LeaderIndexOf(Partition, rafts, ct));

            // The re-seed replaces the projection: the stale hold is gone, the candidacy is released, and the
            // replica holds the value it was missing.
            await WaitUntilAsync(() => !shortNode.KeyValues.DivergenceContainment.IsGated(Partition), timeoutMs: 60_000);
            Assert.True(metrics.Total("kahuna.keyvalues.apply_divergence_repaired") > repairedBefore);
            await WaitUntilAsync(() => shortNode.KeyValues.DurablePreparedIntentStore.Get(hole) is null, timeoutMs: 15_000);
            Assert.False(rafts[@short].IsCandidacyWithheld(Partition), "the repaired replica did not release its candidacy");

            RaftOperationStatus transfer = await rafts[leader].TransferLeadershipAsync(Partition, EndpointOf(@short), ct);
            Assert.True(transfer is RaftOperationStatus.Success or RaftOperationStatus.Pending, $"transfer to the repaired replica: {transfer}");
            await WaitUntilAsync(async () => await rafts[@short].AmILeaderIfHosted(Partition, ct), timeoutMs: 30_000);

            (KeyValueResponseType type, ReadOnlyKeyValueEntry? entry) = await RetryOnMustRetryAsync(
                () => shortNode.LocateAndTryGetValue(HLCTimestamp.Zero, hole, -1, HLCTimestamp.Zero, KeyValueDurability.Persistent, ct).AsTask(),
                r => r.Item1);
            Assert.Equal(KeyValueResponseType.Get, type);
            Assert.Equal("second", Encoding.UTF8.GetString(entry!.Value!));
            Assert.False(shortNode.KeyValues.DivergenceContainment.IsGated(Partition));
        }
        finally
        {
            foreach (KahunaManager manager in managers)
                manager.KeyValues.ReplicationDispatcher.ApplySkipForTesting = null;

            await LeaveCluster(rafts[0], rafts[1], rafts[2]);
        }
    }

    /// <summary>Counts the materializing resolves that found no intent on a live apply, and passes every call on.</summary>
    private sealed class UnresolvedSpy(IResolvedIntentInstaller inner) : IResolvedIntentInstaller
    {
        private int unresolvedOnApply;

        public int UnresolvedOnApply => Volatile.Read(ref unresolvedOnApply);

        public void Install(int partitionId, long logIndex, PreparedIntent intent, bool replay) => inner.Install(partitionId, logIndex, intent, replay);

        public void CompleteEntry(int partitionId, long logIndex, bool replay) => inner.CompleteEntry(partitionId, logIndex, replay);

        public void NoteUnresolvedOnReplay(int partitionId, long logIndex, HLCTimestamp transactionId, long epoch, string key, HLCTimestamp commitTimestamp) =>
            inner.NoteUnresolvedOnReplay(partitionId, logIndex, transactionId, epoch, key, commitTimestamp);

        public void NoteUnresolvedOnApply(int partitionId, long logIndex, HLCTimestamp transactionId, long epoch, string key, HLCTimestamp commitTimestamp)
        {
            Interlocked.Increment(ref unresolvedOnApply);
            inner.NoteUnresolvedOnApply(partitionId, logIndex, transactionId, epoch, key, commitTimestamp);
        }
    }

    /// <summary>
    /// A second copy of a settle is routine: two producers can settle one transaction. Its materializing resolve
    /// finds no intent on any replica, because the first copy installed the value and removed the intent. Every
    /// replica must dismiss it. The second round removes the committed-head memory of every replica, so one proof
    /// alone dismisses the copy: the durable row after the flush, or the queued write when the row is not flushed.
    /// </summary>
    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task SecondCopyOfAMaterializingSettle_IsDismissedOnEveryReplica_AndGatesNothing(bool rowFlushed)
    {
        CancellationToken ct = TestContext.Current.CancellationToken;

        (IRaft[] rafts, IKahuna[] kahunas) = await AssembleCluster(
            Nodes, "memory", Partitions, raftLogger, kahunaLogger,
            configureKahuna: config =>
            {
                config.OnePhaseApplyTimeValidation = true;
                config.DurableMaterializeOnResolve = true;

                // No flush pass runs inside the test: the committed row stays in the queue of the writer.
                if (!rowFlushed)
                    config.DirtyObjectsWriterDelay = 600_000;
            });
        KahunaManager[] managers = [.. kahunas.Cast<KahunaManager>()];

        using MetricCapture metrics = new("action",
            "kahuna.kv.materialization_intent_missing",
            "kahuna.keyvalues.apply_divergence_contained");

        try
        {
            UnresolvedSpy[] spies = new UnresolvedSpy[Nodes];
            for (int i = 0; i < Nodes; i++)
            {
                PreparedIntentStore store = managers[i].KeyValues.DurablePreparedIntentStore;
                spies[i] = new UnresolvedSpy(store.ResolvedIntentInstaller!);
                store.AttachResolvedIntentInstaller(spies[i]);
            }

            int leader = await LeaderIndexOf(Partition, rafts, ct);
            string key = KeysOnPartition(managers[0], Partition, "twice", 1)[0];

            HLCTimestamp transactionId = await CommitKey(managers[leader], key, "value", ct);
            await WaitForAgreement(managers, 1, ct);

            PreparedIntentStore.SettledIdentityEntry settled = Assert.Single(
                managers[leader].KeyValues.DurablePreparedIntentStore.SnapshotSettledIdentities(Partition),
                entry => entry.Key == key && entry.TransactionId == transactionId);

            byte[] SecondCopy() => PreparedIntentStore.SerializeDelta(
            [
                new ResolveIntentCommand(settled.TransactionId, settled.Epoch, key, Commit: true, MaterializeOnResolve: true, settled.SettledAt),
                new RemoveIntentCommand(settled.TransactionId, settled.Epoch, key)
            ]);

            double missedBefore = metrics.Total("kahuna.kv.materialization_intent_missing");

            for (int round = 1; round <= 2; round++)
            {
                if (round == 2)
                {
                    // The head memory is removed. After a confirmed flush no queued write is left to answer, so
                    // the durable row alone can dismiss this copy; without a flush the queued write alone can.
                    foreach (KahunaManager manager in managers)
                    {
                        PreparedIntentStore store = manager.KeyValues.DurablePreparedIntentStore;

                        if (rowFlushed)
                            await WaitUntilAsync(() => store.SettledIntentsAwaitingFlushCount == 0, timeoutMs: 30_000);

                        store.ForgetCommittedHeadsForTesting();
                    }
                }

                Assert.NotNull(await managers[leader].DurableBundleLocal(
                    Partition, [(ReplicationTypes.PreparedIntent, SecondCopy())], terminal: true, stage: 0, [], ct));

                int expected = round;
                foreach (UnresolvedSpy spy in spies)
                    await WaitUntilAsync(() => spy.UnresolvedOnApply >= expected, timeoutMs: 30_000);
            }

            // The check of the durable row runs off the apply path: give it time to answer.
            await Task.Delay(1_000, ct);

            // The settled intent of a row is kept until the flush of that row is confirmed.
            if (!rowFlushed)
            {
                foreach (KahunaManager manager in managers)
                    Assert.True(manager.KeyValues.DurablePreparedIntentStore.SettledIntentsAwaitingFlushCount > 0, "the row was flushed");
            }

            Assert.Equal(missedBefore, metrics.Total("kahuna.kv.materialization_intent_missing"));
            Assert.Equal(0, metrics.Total("kahuna.keyvalues.apply_divergence_contained", "gated"));

            foreach (KahunaManager manager in managers)
                Assert.False(manager.KeyValues.DivergenceContainment.AnyGated);

            (KeyValueResponseType type, ReadOnlyKeyValueEntry? entry) = await RetryOnMustRetryAsync(
                () => managers[leader].LocateAndTryGetValue(HLCTimestamp.Zero, key, -1, HLCTimestamp.Zero, KeyValueDurability.Persistent, ct).AsTask(),
                r => r.Item1);
            Assert.Equal(KeyValueResponseType.Get, type);
            Assert.Equal("value", Encoding.UTF8.GetString(entry!.Value!));
        }
        finally
        {
            await LeaveCluster(rafts[0], rafts[1], rafts[2]);
        }
    }

    /// <summary>
    /// Three materializing resolves with no intent and no row of their key that must not gate. A resolve with no
    /// commit timestamp cannot be judged. A key that routes to another partition is not this partition's to
    /// hold. An entry that an installed snapshot reflects is counted and logged, and the installed projection
    /// answers for it.
    /// </summary>
    [Fact]
    public async Task ResolveWithNoIntent_WithoutACommitTime_AtAForeignKey_OrAtAnInstalledEntry_GatesNothing()
    {
        CancellationToken ct = TestContext.Current.CancellationToken;

        (IRaft[] rafts, IKahuna[] kahunas) = await AssembleCluster(
            Nodes, "memory", Partitions, raftLogger, kahunaLogger,
            configureKahuna: config =>
            {
                config.OnePhaseApplyTimeValidation = true;
                config.DurableMaterializeOnResolve = true;
            });
        KahunaManager[] managers = [.. kahunas.Cast<KahunaManager>()];

        using MetricCapture metrics = new("action",
            "kahuna.kv.materialization_intent_missing",
            "kahuna.keyvalues.apply_divergence_contained");

        try
        {
            UnresolvedSpy[] spies = new UnresolvedSpy[Nodes];
            for (int i = 0; i < Nodes; i++)
            {
                PreparedIntentStore store = managers[i].KeyValues.DurablePreparedIntentStore;
                spies[i] = new UnresolvedSpy(store.ResolvedIntentInstaller!);
                store.AttachResolvedIntentInstaller(spies[i]);
            }

            int leader = await LeaderIndexOf(Partition, rafts, ct);

            // The partition has applied entries on every replica before the resolves arrive.
            await CommitKey(managers[leader], KeysOnPartition(managers[0], Partition, "warm", 1)[0], "w", ct);
            await WaitForAgreement(managers, 1, ct);

            HLCTimestamp commit = new(0, DateTimeOffset.UtcNow.ToUnixTimeMilliseconds(), 0);
            int sent = 0;

            async Task ResolveWithNoIntent(string key, HLCTimestamp commitTimestamp)
            {
                HLCTimestamp transactionId = new(0, commit.L - 1_000 + sent, 0);
                byte[] delta = PreparedIntentStore.SerializeDelta(
                [
                    new ResolveIntentCommand(transactionId, 1, key, Commit: true, MaterializeOnResolve: true, commitTimestamp),
                    new RemoveIntentCommand(transactionId, 1, key)
                ]);

                Assert.NotNull(await managers[leader].DurableBundleLocal(
                    Partition, [(ReplicationTypes.PreparedIntent, delta)], terminal: true, stage: 0, [], ct));

                int expected = ++sent;
                foreach (UnresolvedSpy spy in spies)
                    await WaitUntilAsync(() => spy.UnresolvedOnApply >= expected, timeoutMs: 30_000);

                // The check of the durable row runs off the apply path: give it time to answer.
                await Task.Delay(1_000, ct);
            }

            double missedBefore = metrics.Total("kahuna.kv.materialization_intent_missing");

            await ResolveWithNoIntent(KeysOnPartition(managers[0], Partition, "untimed", 1)[0], HLCTimestamp.Zero);
            Assert.Equal(missedBefore, metrics.Total("kahuna.kv.materialization_intent_missing"));

            await ResolveWithNoIntent(KeysOnPartition(managers[0], Partition + 1, "away", 1)[0], commit);
            Assert.Equal(missedBefore, metrics.Total("kahuna.kv.materialization_intent_missing"));

            // Every replica takes its own slice back as an installed one that reflects the entries to come.
            foreach (KahunaManager manager in managers)
            {
                PreparedIntentStore store = manager.KeyValues.DurablePreparedIntentStore;
                using MemoryStream payload = new();
                store.WritePartitionSection(payload, Partition, static _ => true);
                PreparedIntentStore.PartitionIntentSection section = PreparedIntentStore.DeserializePartitionIntents(payload.ToArray());
                store.ReplacePartitionIntents(
                    Partition, section with { ReflectedThroughIndex = long.MaxValue / 2 }, requireLedger: true, static _ => true);
            }

            await ResolveWithNoIntent(KeysOnPartition(managers[0], Partition, "installed", 1)[0], commit);
            Assert.Equal(missedBefore + Nodes, metrics.Total("kahuna.kv.materialization_intent_missing"));

            Assert.Equal(0, metrics.Total("kahuna.keyvalues.apply_divergence_contained", "gated"));
            foreach (KahunaManager manager in managers)
                Assert.False(manager.KeyValues.DivergenceContainment.AnyGated);
        }
        finally
        {
            await LeaveCluster(rafts[0], rafts[1], rafts[2]);
        }
    }

    /// <summary>
    /// A replica that applied the prepares of committed transactions but dropped their settlements holds their
    /// intents forever once the records age out: record absence cannot be told from a reclaimed commit. Asking the
    /// partition's other replicas resolves it — a majority that settled the intent at or past this node's applied id
    /// proves the settlement is in the log and this replica missed it — and the answer routes to containment
    /// instead of a permanent read-only key.
    /// </summary>
    [Fact]
    public async Task StaleRecordlessHold_IsProvenByThePeers_AndContained()
    {
        CancellationToken ct = TestContext.Current.CancellationToken;

        (IRaft[] rafts, IKahuna[] kahunas) = await AssembleCluster(
            Nodes, "memory", Partitions, raftLogger, kahunaLogger,
            configureKahuna: config =>
            {
                config.TransactionOutcomeRetentionTtl = TimeSpan.FromSeconds(2);
                config.CompletionReceiptRetentionTtl = TimeSpan.FromSeconds(2);
                config.DurableMaintenanceInterval = TimeSpan.FromSeconds(1);
                config.CollectionInterval = TimeSpan.FromSeconds(1);
                config.DurableDecisionDeadlineFloorMs = 1_000;
                config.DurableDecisionDeadlineCeilingMs = 1_000;
            });
        KahunaManager[] managers = [.. kahunas.Cast<KahunaManager>()];

        using MetricCapture metrics = new("action",
            "kahuna.transactions.recordless_intents_stale_detected",
            "kahuna.keyvalues.apply_divergence_contained");

        try
        {
            int leader = await LeaderIndexOf(Partition, rafts, ct);
            int @short = (leader + 1) % Nodes;

            string[] warm = KeysOnPartition(managers[0], Partition, "warm", 2);
            foreach (string key in warm)
                await CommitKey(managers[leader], key, "w", ct);
            await WaitForAgreement(managers, warm.Length, ct);

            // Drop only the settlements (intent deltas without a prepare) and the completion receipts on the short
            // replica: the prepares apply, the commits never settle there, and no receipt can later vouch for them.
            string[] keys = KeysOnPartition(managers[0], Partition, "hold", 3);
            managers[@short].KeyValues.ReplicationDispatcher.ApplySkipForTesting = (partition, log) =>
            {
                if (partition != Partition)
                    return false;

                if (log.LogType == ReplicationTypes.CompletionReceipt)
                    return true;

                if (log.LogType != ReplicationTypes.PreparedIntent)
                    return false;

                foreach (PreparedIntentCommand command in PreparedIntentStore.DecodeDelta(log.LogData!))
                    if (command is PrepareIntentCommand)
                        return false;

                return true;
            };

            List<HLCTimestamp> transactions = [];
            foreach (string key in keys)
                transactions.Add(await CommitKey(managers[leader], key, "h", ct));

            KahunaManager shortNode = managers[@short];
            KahunaManager leaderNode = managers[leader];
            await WaitUntilAsync(async () =>
            {
                KeyValueApplyFingerprint? a = await FingerprintOf(leaderNode, ct);
                KeyValueApplyFingerprint? b = await FingerprintOf(shortNode, ct);
                return a is not null && b is not null
                    && a.Value.AppliedLogId == b.Value.AppliedLogId && a.Value.LiveIntents == 0 && b.Value.LiveIntents == keys.Length;
            }, timeoutMs: 30_000);

            managers[@short].KeyValues.ReplicationDispatcher.ApplySkipForTesting = null;

            // The anchor leader reclaims the records once they age out, and the purge replicates: the short
            // replica's intents become record-less.
            await WaitUntilAsync(() =>
            {
                foreach (HLCTimestamp transactionId in transactions)
                    if (managers[@short].KeyValues.DurableTransactionRecordStore.Get(transactionId, 1) is not null)
                        return false;

                return true;
            }, timeoutMs: 60_000);

            // Promote the short replica with its fingerprint masked, so the leader-change comparison does not catch
            // it first: this test is about the recovery sweep's own cross-check, the second line of defence.
            int held = keys.Length;
            managers[@short].KeyValues.ApplyFingerprintOverrideForTesting = (partition, real) =>
                partition == Partition && real is not null
                    ? real.Value with { CommittedHeads = real.Value.CommittedHeads + held, LiveIntents = real.Value.LiveIntents - held, HasDigests = false }
                    : real;

            double staleBefore = metrics.Total("kahuna.transactions.recordless_intents_stale_detected");

            RaftOperationStatus transfer = await rafts[leader].TransferLeadershipAsync(Partition, EndpointOf(@short), ct);
            AssertHandedOverToAReplicaThatRelinquishes(transfer);

            // The sweep holds the record-less intents, asks the peers, is told they settled them, and gates the
            // partition. The sweep runs on the partition's leader alone and the fingerprint comparison is masked,
            // so the gate on this replica is also the proof that it was promoted. Its term is not polled for:
            // the sweep can gate the partition and hand it on before a poll of who leads samples that term.
            await WaitUntilAsync(() => managers[@short].KeyValues.DivergenceContainment.IsGated(Partition), timeoutMs: 60_000);
            Assert.True(
                metrics.Total("kahuna.transactions.recordless_intents_stale_detected") > staleBefore,
                "the short replica was gated without its recovery sweep proving a hold stale");

            await WaitUntilNotLeading(rafts[@short], ct);
            Assert.NotEqual(@short, await LeaderIndexOf(Partition, rafts, ct));
            Assert.True(metrics.Total("kahuna.keyvalues.apply_divergence_contained", "gated") >= 1);

            // Nothing was presumed locally: the re-seed replaces the projection, and the install carries the
            // peers' settled state, so the holds drop to zero once the gate lifts.
            await WaitUntilAsync(() => !managers[@short].KeyValues.DivergenceContainment.IsGated(Partition), timeoutMs: 60_000);
            await WaitUntilAsync(() =>
            {
                foreach (string key in keys)
                    if (managers[@short].KeyValues.DurablePreparedIntentStore.Get(key) is not null)
                        return false;

                return true;
            }, timeoutMs: 15_000);
            Assert.False(rafts[@short].IsCandidacyWithheld(Partition));

            // The keys are readable through the repaired node with the values the peers settled.
            foreach (string key in keys)
            {
                (KeyValueResponseType type, ReadOnlyKeyValueEntry? entry) = await RetryOnMustRetryAsync(
                    () => managers[@short].LocateAndTryGetValue(HLCTimestamp.Zero, key, -1, HLCTimestamp.Zero, KeyValueDurability.Persistent, ct).AsTask(),
                    r => r.Item1);
                Assert.Equal(KeyValueResponseType.Get, type);
                Assert.Equal("h", Encoding.UTF8.GetString(entry!.Value!));
            }
        }
        finally
        {
            foreach (KahunaManager manager in managers)
            {
                manager.KeyValues.ReplicationDispatcher.ApplySkipForTesting = null;
                manager.KeyValues.ApplyFingerprintOverrideForTesting = null;
            }

            await LeaveCluster(rafts[0], rafts[1], rafts[2]);
        }
    }

    /// <summary>
    /// Makes replica <paramref name="odd"/> miss the second commit of <paramref name="key"/>: the key is committed as
    /// v1 on every replica, then as v2 while the replica drops every committed entry of the partition. Afterwards
    /// the replica reports the same applied kv log id and the same number of committed heads as its peers, and only
    /// the head digest differs: the key is one commit behind on it.
    /// </summary>
    private static async Task DivergeOneHead(KahunaManager[] managers, int leader, int odd, string key, long minHeads, CancellationToken ct)
    {
        await CommitKey(managers[leader], key, "v1", ct);
        await WaitForAgreement(managers, minHeads, ct);

        managers[odd].KeyValues.ReplicationDispatcher.ApplySkipForTesting = (partition, _) => partition == Partition;

        try
        {
            await CommitKey(managers[leader], key, "v2", ct);

            KahunaManager oddNode = managers[odd];
            KahunaManager leaderNode = managers[leader];
            await WaitUntilAsync(async () =>
            {
                KeyValueApplyFingerprint? a = await FingerprintOf(leaderNode, ct);
                KeyValueApplyFingerprint? b = await FingerprintOf(oddNode, ct);
                return a is not null && b is not null
                    && a.Value.AppliedLogId == b.Value.AppliedLogId && a.Value.CommittedHeads == b.Value.CommittedHeads
                    && a.Value.HasDigests && b.Value.HasDigests && a.Value.HeadDigest != b.Value.HeadDigest
                    && a.Value.LiveIntents == 0 && b.Value.LiveIntents == 0;
            }, timeoutMs: 30_000);
        }
        finally
        {
            managers[odd].KeyValues.ReplicationDispatcher.ApplySkipForTesting = null;
        }
    }

    /// <summary>Waits until no comparison of the partition ran on the node for <paramref name="quiet"/>.</summary>
    private static async Task WaitUntilNoComparisonFor(KeyValueReplicationDispatcher dispatcher, TimeSpan quiet, CancellationToken ct)
    {
        long quietSince = -1;
        await WaitUntilAsync(async () =>
        {
            if (dispatcher.IsLeaderChangeComparisonInFlight(Partition))
            {
                quietSince = -1;
            }
            else if (quietSince < 0)
            {
                quietSince = Environment.TickCount64;
            }

            await Task.Delay(50, ct);
            return quietSince >= 0 && Environment.TickCount64 - quietSince >= quiet.TotalMilliseconds;
        }, timeoutMs: 30_000);
    }

    /// <summary>Polls <paramref name="condition"/> until it holds or <paramref name="timeoutMs"/> passes; returns whether it held.</summary>
    private static async Task<bool> Within(Func<Task<bool>> condition, int timeoutMs, CancellationToken ct)
    {
        long deadline = Environment.TickCount64 + timeoutMs;
        while (Environment.TickCount64 < deadline)
        {
            if (await condition())
                return true;

            await Task.Delay(50, ct);
        }

        return false;
    }

    /// <summary>
    /// Makes replica <paramref name="odd"/> lead the partition after a leader-change comparison that did not settle:
    /// its background retry runs, <paramref name="armed"/> holds, and no comparison of the partition ran on it for a
    /// while. The comparison names no replica, so containment must not act: the replica is never gated here. A stall
    /// of the host can still depose it through check-quorum; leadership is then handed back to it, up to 5 times.
    /// </summary>
    private static async Task LeadAfterAnUnsettledComparison(
        IRaft[] rafts, KahunaManager[] managers, int odd, Func<Task<bool>> armed, TimeSpan quiet, ITestOutputHelper output, CancellationToken ct)
    {
        KeyValueReplicationDispatcher dispatcher = managers[odd].KeyValues.ReplicationDispatcher;
        string endpoint = EndpointOf(odd);

        for (int attempt = 1; attempt <= 5; attempt++)
        {
            if (!await rafts[odd].AmILeaderIfHosted(Partition, ct))
            {
                int current = await LeaderIndexOf(Partition, rafts, ct);
                if (current != odd)
                {
                    RaftOperationStatus transfer = await rafts[current].TransferLeadershipAsync(Partition, endpoint, ct);
                    output.WriteLine($"transfer to the odd replica {endpoint}, attempt {attempt}: {transfer}");
                }

                if (!await Within(async () => await rafts[odd].AmILeaderIfHosted(Partition, ct), 30_000, ct))
                    continue;
            }

            bool ready = await Within(async () =>
                dispatcher.LastNotifiedLeader(Partition) == endpoint
                && dispatcher.IsComparisonRetryRunning(Partition)
                && await armed(), 30_000, ct);

            if (ready)
                await WaitUntilNoComparisonFor(dispatcher, quiet, ct);

            Assert.False(managers[odd].KeyValues.DivergenceContainment.IsGated(Partition), "a comparison that names no replica contained the odd replica");

            if (ready && await rafts[odd].AmILeaderIfHosted(Partition, ct))
                return;

            output.WriteLine($"the odd replica {endpoint} lost leadership before the comparison could name it (attempt {attempt})");
        }

        Assert.Fail("the odd replica did not keep leadership through 5 attempts");
    }

    /// <summary>Reads <paramref name="key"/> through the locating path of <paramref name="node"/>.</summary>
    private static async Task<string> ReadThrough(KahunaManager node, string key, CancellationToken ct)
    {
        (KeyValueResponseType type, ReadOnlyKeyValueEntry? entry) = await RetryOnMustRetryAsync(
            () => node.LocateAndTryGetValue(HLCTimestamp.Zero, key, -1, HLCTimestamp.Zero, KeyValueDurability.Persistent, ct).AsTask(),
            r => r.Item1);
        Assert.Equal(KeyValueResponseType.Get, type);
        return Encoding.UTF8.GetString(entry!.Value!);
    }

    /// <summary>
    /// One optimistic read-modify-write of <paramref name="key"/> through <paramref name="session"/>, bounded in time.
    /// Returns the commit answer, or MustRetry when a step did not succeed or the bound ran out.
    /// </summary>
    private static async Task<KeyValueResponseType> TryReadModifyWrite(KahunaManager session, string key, string value, CancellationToken ct)
    {
        using CancellationTokenSource bound = CancellationTokenSource.CreateLinkedTokenSource(ct);
        bound.CancelAfter(10_000);

        try
        {
            (KeyValueResponseType startType, TransactionHandle handle) = await session.LocateAndStartTransaction(
                new KeyValueTransactionOptions
                {
                    CoordinatorKey = key,
                    Locking = KeyValueTransactionLocking.Optimistic,
                    Timeout = 5_000
                }, bound.Token);
            if (startType != KeyValueResponseType.Set)
                return KeyValueResponseType.MustRetry;

            (KeyValueResponseType readType, _) = await session.LocateAndTryGetValue(
                handle.TransactionId, key, -1, HLCTimestamp.Zero, KeyValueDurability.Persistent, bound.Token,
                coordinatorKey: handle.CoordinatorKey, operationId: TransactionOperationId.NewRandom());
            if (readType != KeyValueResponseType.Get)
                return KeyValueResponseType.MustRetry;

            (KeyValueResponseType setType, _, _) = await session.LocateAndTrySetKeyValue(
                handle.TransactionId, key, Encoding.UTF8.GetBytes(value), null, -1, KeyValueFlags.Set, 0, KeyValueDurability.Persistent, bound.Token,
                coordinatorKey: handle.CoordinatorKey, operationId: TransactionOperationId.NewRandom());
            if (setType != KeyValueResponseType.Set)
                return KeyValueResponseType.MustRetry;

            return (await session.LocateAndCommitTransaction(handle, bound.Token)).Type;
        }
        catch (OperationCanceledException) when (!ct.IsCancellationRequested)
        {
            return KeyValueResponseType.MustRetry;
        }
    }

    /// <summary>
    /// A replica that is one commit behind on one key holds as many committed heads as its peers at the same applied
    /// log id, so the head counts name no side. The two other replicas hold the same heads, so the leader-change
    /// comparison names the odd replica when it is promoted: it gates the partition, hands leadership to a replica of
    /// the majority, serves the key's acknowledged value through the successor, and is repaired by an install.
    /// </summary>
    [Fact]
    public async Task LeaderOneCommitBehindOnAKey_IsContainedAtTheLeaderChange_ByTheReplicasThatAgree()
    {
        CancellationToken ct = TestContext.Current.CancellationToken;

        (IRaft[] rafts, IKahuna[] kahunas) = await AssembleCluster(Nodes, "memory", Partitions, raftLogger, kahunaLogger);
        KahunaManager[] managers = [.. kahunas.Cast<KahunaManager>()];

        try
        {
            int leader = await LeaderIndexOf(Partition, rafts, ct);
            int odd = (leader + 1) % Nodes;

            string[] warm = KeysOnPartition(managers[0], Partition, "warm", 4);
            foreach (string warmKey in warm)
                await CommitKey(managers[leader], warmKey, "w", ct);
            await WaitForAgreement(managers, warm.Length, ct);

            string key = KeysOnPartition(managers[0], Partition, "odd", 1)[0];
            await DivergeOneHead(managers, leader, odd, key, warm.Length + 1, ct);

            RaftOperationStatus transfer = await rafts[leader].TransferLeadershipAsync(Partition, EndpointOf(odd), ct);
            AssertHandedOverToAReplicaThatRelinquishes(transfer);

            await WaitUntilAsync(() => managers[odd].KeyValues.DivergenceContainment.IsGated(Partition), timeoutMs: 40_000);
            await WaitUntilNotLeading(rafts[odd], ct);
            int successor = await LeaderIndexOf(Partition, rafts, ct);
            Assert.NotEqual(odd, successor);
            Assert.True(rafts[odd].IsCandidacyWithheld(Partition), "the gated replica did not withhold its candidacy");

            // The odd replica refuses to serve the key from its own projection, and its locating path reaches the
            // successor, which holds the acknowledged value.
            (KeyValueResponseType localType, _) = await managers[odd].TryGetValue(
                HLCTimestamp.Zero, key, -1, HLCTimestamp.Zero, KeyValueDurability.Persistent);
            Assert.Equal(KeyValueResponseType.MustRetry, localType);
            Assert.Equal("v2", await ReadThrough(managers[odd], key, ct));

            // The re-seed lifts the gate, and every replica then holds the same heads.
            await WaitUntilAsync(() => !managers[odd].KeyValues.DivergenceContainment.IsGated(Partition), timeoutMs: 60_000);
            successor = await LeaderIndexOf(Partition, rafts, ct);
            string after = KeysOnPartition(managers[0], Partition, "after", 1)[0];
            await CommitKey(managers[successor], after, "a", ct);
            await WaitForAgreement(managers, warm.Length + 2, ct);
        }
        finally
        {
            foreach (KahunaManager manager in managers)
                manager.KeyValues.ReplicationDispatcher.ApplySkipForTesting = null;

            await LeaveCluster(rafts[0], rafts[1], rafts[2]);
        }
    }

    /// <summary>
    /// The replica that is one commit behind on a key is promoted while a third replica does not answer the
    /// fingerprint read. The leader-change comparison compares one peer of two, finds no majority and leaves the
    /// replica leading. The replica then compares again in the background while it leads. When the third replica
    /// answers again, a round of that retry names the replica, and it contains itself.
    /// </summary>
    [Fact]
    public async Task LeaderOneCommitBehindOnAKey_PromotedWithAPeerSilent_IsContainedByTheBackgroundRetry()
    {
        CancellationToken ct = TestContext.Current.CancellationToken;

        (IRaft[] rafts, IKahuna[] kahunas) = await AssembleCluster(Nodes, "memory", Partitions, raftLogger, kahunaLogger);
        KahunaManager[] managers = [.. kahunas.Cast<KahunaManager>()];

        try
        {
            int leader = await LeaderIndexOf(Partition, rafts, ct);
            int odd = (leader + 1) % Nodes;
            int silent = (leader + 2) % Nodes;

            string[] warm = KeysOnPartition(managers[0], Partition, "warm", 4);
            foreach (string warmKey in warm)
                await CommitKey(managers[leader], warmKey, "w", ct);
            await WaitForAgreement(managers, warm.Length, ct);

            string key = KeysOnPartition(managers[0], Partition, "odd", 1)[0];
            await DivergeOneHead(managers, leader, odd, key, warm.Length + 1, ct);

            managers[silent].KeyValues.ReplicationDispatcher.ApplyFingerprintOverrideForTesting =
                (partition, real) => partition == Partition ? null : real;

            KeyValueReplicationDispatcher oddDispatcher = managers[odd].KeyValues.ReplicationDispatcher;

            // Short rounds keep the time between the third replica's first answer and the next round small.
            oddDispatcher.ComparisonRetryFirstDelay = TimeSpan.FromMilliseconds(250);

            // The leader-change comparison did not settle, so the retry runs. Two of its rounds pass with the third
            // replica silent, and the odd replica keeps leading: a comparison that names no replica contains none.
            long roundsBefore = oddDispatcher.ComparisonRetryRounds;
            await LeadAfterAnUnsettledComparison(
                rafts, managers, odd, () => Task.FromResult(oddDispatcher.ComparisonRetryRounds >= roundsBefore + 2),
                TimeSpan.FromMilliseconds(100), output, ct);

            managers[silent].KeyValues.ReplicationDispatcher.ApplyFingerprintOverrideForTesting = null;
            long roundsAtAnswer = oddDispatcher.ComparisonRetryRounds;

            await WaitUntilAsync(() => managers[odd].KeyValues.DivergenceContainment.IsGated(Partition), timeoutMs: 60_000);
            Assert.True(oddDispatcher.ComparisonRetryRounds > roundsAtAnswer, "the odd replica was contained before a round of the retry ran");
            await WaitUntilNotLeading(rafts[odd], ct);
            int successor = await LeaderIndexOf(Partition, rafts, ct);
            Assert.NotEqual(odd, successor);
            Assert.Equal(0, oddDispatcher.FenceWedgeComparisons);

            Assert.Equal("v2", await ReadThrough(managers[odd], key, ct));
        }
        finally
        {
            foreach (KahunaManager manager in managers)
            {
                manager.KeyValues.ReplicationDispatcher.ApplySkipForTesting = null;
                manager.KeyValues.ReplicationDispatcher.ApplyFingerprintOverrideForTesting = null;
            }

            await LeaveCluster(rafts[0], rafts[1], rafts[2]);
        }
    }

    /// <summary>
    /// The replica that is one commit behind on a key leads after a comparison that did not settle, and its
    /// background retry is held back. Every write of the key that it coordinates stages a revision that its peers
    /// already hold, so their fences refuse the prepares again and again. A peer reports the refusals to the leader,
    /// the leader holds a lower head of the key, compares, is named, and contains itself. No write that the stale
    /// leader acknowledged is lost, and the key takes writes again through the successor.
    /// </summary>
    [Fact]
    public async Task LeaderOneCommitBehindOnAKey_WhosePeersRefuseItsPrepares_IsContainedByTheirReport()
    {
        CancellationToken ct = TestContext.Current.CancellationToken;

        (IRaft[] rafts, IKahuna[] kahunas) = await AssembleCluster(Nodes, "memory", Partitions, raftLogger, kahunaLogger,
            // The refused prepares are those of the two-phase path. With the validation at apply each write is one phase.
            configureKahuna: static configuration => configuration.OnePhaseApplyTimeValidation = false);
        KahunaManager[] managers = [.. kahunas.Cast<KahunaManager>()];

        try
        {
            // Only the report of fence refusals may start the comparison that contains the odd replica.
            foreach (KahunaManager manager in managers)
                manager.KeyValues.ReplicationDispatcher.ComparisonRetryFirstDelay = TimeSpan.FromMinutes(30);

            int leader = await LeaderIndexOf(Partition, rafts, ct);
            int odd = (leader + 1) % Nodes;
            int silent = (leader + 2) % Nodes;

            string[] warm = KeysOnPartition(managers[0], Partition, "warm", 4);
            foreach (string warmKey in warm)
                await CommitKey(managers[leader], warmKey, "w", ct);
            await WaitForAgreement(managers, warm.Length, ct);

            string key = KeysOnPartition(managers[0], Partition, "odd", 1)[0];
            await DivergeOneHead(managers, leader, odd, key, warm.Length + 1, ct);

            managers[silent].KeyValues.ReplicationDispatcher.ApplyFingerprintOverrideForTesting =
                (partition, real) => partition == Partition ? null : real;

            KeyValueReplicationDispatcher oddDispatcher = managers[odd].KeyValues.ReplicationDispatcher;

            // The leader-change comparison ended without a majority and started the held-back retry. A second
            // notification of the same change runs the comparison again, so the third replica answers again only
            // when no comparison has run for a while.
            await LeadAfterAnUnsettledComparison(rafts, managers, odd, () => Task.FromResult(true), TimeSpan.FromSeconds(2), output, ct);
            managers[silent].KeyValues.ReplicationDispatcher.ApplyFingerprintOverrideForTesting = null;

            // The stale leader reads v1 and stages the revision that its peers hold for v2.
            string acknowledged = "v2";
            int attempt = 0;
            await WaitUntilAsync(async () =>
            {
                if (managers[odd].KeyValues.DivergenceContainment.IsGated(Partition))
                    return true;

                string value = $"w{++attempt}";
                KeyValueResponseType answer = await TryReadModifyWrite(managers[odd], key, value, ct);
                output.WriteLine($"write {value} through {EndpointOf(odd)}: {answer}");
                if (answer == KeyValueResponseType.Committed)
                    acknowledged = value;

                return managers[odd].KeyValues.DivergenceContainment.IsGated(Partition);
            }, timeoutMs: 90_000);

            await WaitUntilNotLeading(rafts[odd], ct);
            int successor = await LeaderIndexOf(Partition, rafts, ct);
            Assert.NotEqual(odd, successor);
            Assert.True(oddDispatcher.FenceWedgeComparisons >= 1, "no report of fence refusals started a comparison on the odd replica");
            Assert.Equal(0, oddDispatcher.ComparisonRetryRounds);

            Assert.Equal(acknowledged, await ReadThrough(managers[successor], key, ct));

            await CommitKey(managers[successor], key, "after", ct);
            Assert.Equal("after", await ReadThrough(managers[successor], key, ct));
        }
        finally
        {
            foreach (KahunaManager manager in managers)
            {
                manager.KeyValues.ReplicationDispatcher.ApplySkipForTesting = null;
                manager.KeyValues.ReplicationDispatcher.ApplyFingerprintOverrideForTesting = null;
            }

            await LeaveCluster(rafts[0], rafts[1], rafts[2]);
        }
    }
}
