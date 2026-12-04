using Kahuna.Server.KeyValues;
using Kahuna.Server.KeyValues.Transactions;
using Kahuna.Server.KeyValues.Transactions.Data;
using Kahuna.Server.Replication;
using Kahuna.Shared.KeyValue;
using Kommander.Data;
using Kommander.Time;

namespace Kahuna.Server.Tests;

/// <summary>
/// The digests of the apply fingerprint. A slice's head digest depends only on the heads the slice holds, so a
/// replica that applied the log, a replica that reloaded a checkpoint and a replica that installed a snapshot
/// hold the same digest. A replica that missed one head move holds the same head count and a different digest,
/// which the counts alone do not show.
/// </summary>
public sealed class TestApplyFingerprintDigest : IDisposable
{
    private const int Partition = 3;

    // Commit times 10 s apart, so each head has its own second and the 15 s minimum horizon never binds.
    private const long StepMs = 10_000;

    private const long BaseMs = 100_000;

    private readonly string dir = Path.Combine(Path.GetTempPath(), "kahuna-fingerprint-digest-" + Guid.NewGuid().ToString("N"));

    public TestApplyFingerprintDigest() => Directory.CreateDirectory(dir);

    public void Dispose()
    {
        try { Directory.Delete(dir, recursive: true); } catch { /* best effort */ }
    }

    private static HLCTimestamp Ts(long l) => new(0, l, 0);

    private static PreparedIntent MakeIntent(string key, long txPhysical, long revision) => new(
        TransactionId: Ts(txPhysical), Epoch: 1, Key: key,
        ManifestHash: 0, RecordAnchorKey: key,
        CommitTimestamp: Ts(txPhysical + 1),
        State: KeyValueState.Set, Value: [1], Bucket: null,
        Revision: revision, Expires: HLCTimestamp.Zero, NoRevision: false,
        BaseRevision: PreparedIntent.UnknownBaseRevision, BaseState: KeyValueState.Undefined,
        RecoveryDeadline: HLCTimestamp.Zero, Resolution: PreparedIntentResolution.Pending);

    private static RaftLog[] CommitLog(PreparedIntent intent) =>
    [
        Log(new PrepareIntentCommand(intent)),
        Log(new ResolveIntentCommand(intent.TransactionId, intent.Epoch, intent.Key, Commit: true)),
        Log(new RemoveIntentCommand(intent.TransactionId, intent.Epoch, intent.Key))
    ];

    private static RaftLog Log(params PreparedIntentCommand[] commands) =>
        new() { LogType = ReplicationTypes.PreparedIntent, LogData = [.. PreparedIntentStore.SerializeDelta(commands)] };

    private static void Apply(PreparedIntentStore store, IEnumerable<RaftLog> logs)
    {
        foreach (RaftLog log in logs)
            Assert.True(store.Replicate(Partition, log));
    }

    /// <summary>Eight keys committed once each, then <paramref name="rounds"/> more commits of every key, then
    /// <paramref name="newKeys"/> keys committed once each. Commit times grow by <see cref="StepMs"/>.</summary>
    private static List<RaftLog> MovesLog(int rounds, int newKeys)
    {
        List<RaftLog> logs = [];
        int step = 0;

        for (int round = 0; round <= rounds; round++)
        {
            for (int i = 0; i < 8; i++)
                logs.AddRange(CommitLog(MakeIntent($"m/{i:D2}", BaseMs + step++ * StepMs, revision: round + 1)));
        }

        for (int i = 0; i < newKeys; i++)
            logs.AddRange(CommitLog(MakeIntent($"n/{i:D2}", BaseMs + step++ * StepMs, revision: 1)));

        return logs;
    }

    private static void AssertRunningDigestIsExact(PreparedIntentStore store)
    {
        (long count, ulong digest, long total) = store.CommittedHeadFingerprintForPartition(Partition);
        (ulong recomputed, long recomputedTotal) = store.RecomputeCommittedHeadDigestForTesting(Partition);

        Assert.Equal(store.SnapshotLedger(Partition).Count, count);
        Assert.Equal(recomputed, digest);
        Assert.Equal(recomputedTotal, total);
    }

    [Fact]
    public void HeadMoves_AndPrunes_KeepTheRunningDigestExact()
    {
        PreparedIntentStore store = new();
        store.ConfigureCommittedHeadLedgerBound(maxEntries: 8);

        List<RaftLog> log = MovesLog(rounds: 3, newKeys: 12);
        ulong previous = 0;

        // One commit is three entries: check the digest after each one.
        for (int i = 0; i < log.Count; i += 3)
        {
            Apply(store, log.Skip(i).Take(3));
            AssertRunningDigestIsExact(store);

            (_, ulong digest, _) = store.CommittedHeadFingerprintForPartition(Partition);
            Assert.NotEqual(previous, digest);
            previous = digest;
        }

        // The new keys passed the budget, so the bound dropped the oldest heads.
        Assert.True(store.GetLedgerSizeFloor(Partition) > 0);
    }

    [Fact]
    public void SameHeads_ReachedInAnotherOrder_GiveTheSameDigest()
    {
        PreparedIntent a1 = MakeIntent("o/a", BaseMs, revision: 1);
        PreparedIntent b1 = MakeIntent("o/b", BaseMs + StepMs, revision: 1);
        PreparedIntent a2 = MakeIntent("o/a", BaseMs + 2 * StepMs, revision: 2);
        PreparedIntent c1 = MakeIntent("o/c", BaseMs + 3 * StepMs, revision: 1);

        PreparedIntentStore first = new();
        Apply(first, [.. CommitLog(a1), .. CommitLog(b1), .. CommitLog(a2), .. CommitLog(c1)]);

        PreparedIntentStore second = new();
        Apply(second, [.. CommitLog(c1), .. CommitLog(a1), .. CommitLog(b1), .. CommitLog(a2)]);

        Assert.Equal(first.CommittedHeadFingerprintForPartition(Partition), second.CommittedHeadFingerprintForPartition(Partition));
        Assert.Equal((3L, 4L), (first.CommittedHeadFingerprintForPartition(Partition).Count, first.CommittedHeadFingerprintForPartition(Partition).RevisionTotal));
    }

    [Fact]
    public void ReplicaThatMissedAHeadMove_HoldsTheSameCount_AndADifferentDigest()
    {
        PreparedIntent first = MakeIntent("w/k", BaseMs, revision: 381);
        PreparedIntent second = MakeIntent("w/k", BaseMs + StepMs, revision: 408);

        PreparedIntentStore complete = new();
        Apply(complete, [.. CommitLog(first), .. CommitLog(second)]);

        PreparedIntentStore incomplete = new();
        Apply(incomplete, CommitLog(first));

        (long completeCount, ulong completeDigest, long completeTotal) = complete.CommittedHeadFingerprintForPartition(Partition);
        (long incompleteCount, ulong incompleteDigest, long incompleteTotal) = incomplete.CommittedHeadFingerprintForPartition(Partition);

        Assert.Equal(completeCount, incompleteCount);
        Assert.NotEqual(completeDigest, incompleteDigest);
        Assert.Equal(408, completeTotal);
        Assert.Equal(381, incompleteTotal);
    }

    [Fact]
    public void CheckpointReload_ReachesTheDigestOfTheLiveReplica()
    {
        List<RaftLog> log = MovesLog(rounds: 2, newKeys: 10);
        int checkpointAt = log.Count / 2 / 3 * 3;

        PreparedIntentStore live = new();
        live.ConfigureCommittedHeadLedgerBound(maxEntries: 8);
        Apply(live, log);

        PreparedIntentStore first = new(dir, "rev", null);
        first.ConfigureCommittedHeadLedgerBound(maxEntries: 8);
        first.AttachPartitionResolver(_ => Partition);
        Apply(first, log.Take(checkpointAt));
        Assert.True(first.PersistSnapshot(Partition));

        // The reloaded slice holds the digest of the slice it saved.
        PreparedIntentStore restarted = new(dir, "rev", null);
        restarted.ConfigureCommittedHeadLedgerBound(maxEntries: 8);
        Assert.Equal(first.CommittedHeadFingerprintForPartition(Partition), restarted.CommittedHeadFingerprintForPartition(Partition));
        AssertRunningDigestIsExact(restarted);

        // A replay of the whole log over the reloaded slice reaches the live replica's digest.
        Apply(restarted, log);
        Assert.Equal(live.CommittedHeadFingerprintForPartition(Partition), restarted.CommittedHeadFingerprintForPartition(Partition));
        AssertRunningDigestIsExact(restarted);
    }

    [Fact]
    public void SnapshotInstall_ReachesTheDigestOfTheLiveReplica()
    {
        List<RaftLog> log = MovesLog(rounds: 2, newKeys: 10);
        int exportAt = log.Count / 2 / 3 * 3;

        PreparedIntentStore live = new();
        live.ConfigureCommittedHeadLedgerBound(maxEntries: 8);
        Apply(live, log);

        PreparedIntentStore exporter = new();
        exporter.ConfigureCommittedHeadLedgerBound(maxEntries: 8);
        Apply(exporter, log.Take(exportAt));
        byte[] section = exporter.SerializePartitionIntents(Partition, [.. exporter.SnapshotRange(null, null)]);

        PreparedIntentStore installed = new();
        installed.ConfigureCommittedHeadLedgerBound(maxEntries: 8);
        installed.ImportPartitionIntents(Partition, PreparedIntentStore.DeserializePartitionIntents(section), requireLedger: true);
        Assert.Equal(exporter.CommittedHeadFingerprintForPartition(Partition), installed.CommittedHeadFingerprintForPartition(Partition));
        AssertRunningDigestIsExact(installed);

        // The receiver replays entries from below the snapshot's position, then the tail.
        Apply(installed, log.Skip(exportAt - 9));
        Assert.Equal(live.CommittedHeadFingerprintForPartition(Partition), installed.CommittedHeadFingerprintForPartition(Partition));
        AssertRunningDigestIsExact(installed);
    }

    [Fact]
    public void LiveIntentDigest_FollowsTheStagedRevision_NotTheOrderOfThePrepares()
    {
        PreparedIntent x = MakeIntent("i/x", BaseMs, revision: 3);
        PreparedIntent y = MakeIntent("i/y", BaseMs + StepMs, revision: 1);

        PreparedIntentStore first = new();
        Apply(first, [Log(new PrepareIntentCommand(x)), Log(new PrepareIntentCommand(y))]);

        PreparedIntentStore second = new();
        Apply(second, [Log(new PrepareIntentCommand(y)), Log(new PrepareIntentCommand(x))]);

        PreparedIntentStore otherRevision = new();
        Apply(otherRevision, [Log(new PrepareIntentCommand(x with { Revision = 4 })), Log(new PrepareIntentCommand(y))]);

        (int count, ulong digest) = first.LiveIntentFingerprintForPartition(Partition);
        Assert.Equal(2, count);
        Assert.Equal((count, digest), second.LiveIntentFingerprintForPartition(Partition));

        (int otherCount, ulong otherDigest) = otherRevision.LiveIntentFingerprintForPartition(Partition);
        Assert.Equal(count, otherCount);
        Assert.NotEqual(digest, otherDigest);

        // A settled intent leaves the digest.
        Apply(first, [Log(new ResolveIntentCommand(x.TransactionId, x.Epoch, x.Key, Commit: true)), Log(new RemoveIntentCommand(x.TransactionId, x.Epoch, x.Key))]);
        PreparedIntentStore onlyY = new();
        Apply(onlyY, [Log(new PrepareIntentCommand(y))]);
        Assert.Equal(onlyY.LiveIntentFingerprintForPartition(Partition), first.LiveIntentFingerprintForPartition(Partition));
    }
}
