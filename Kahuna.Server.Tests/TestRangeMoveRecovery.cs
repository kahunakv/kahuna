using System.Collections.Concurrent;
using Kahuna.Server.KeyValues.Ranges;
using Kahuna.Server.Replication;
using Kahuna.Server.Replication.Protos;
using Kahuna.Server.Time;
using Kommander.Data;
using Kommander.Time;
using Microsoft.Extensions.Logging.Abstractions;

namespace Kahuna.Server.Tests;

/// <summary>
/// What a node does with the leftovers of a range move that failed or whose process died: the leader of the source
/// partition lifts the seal only after it knows that the move can never cut over, and the leader of the meta partition
/// releases the quiesce of a move that does not run there.
/// </summary>
public sealed class TestRangeMoveRecovery : BaseCluster
{
    private const string Space = "t:rec";

    private const int Source = 3;

    private const int Destination = 7;

    private static readonly HLCTimestamp Move = new(1, 500, 0);

    private static readonly RangeSeal MovedHalf = new(Space, $"{Space}/m", null, 2, Move);

    private static CancellationToken Ct => TestContext.Current.CancellationToken;

    private static RangeDescriptor Range(string? start, string? end, int partition, long generation) => new()
    {
        KeySpace = Space,
        StartKey = start is null ? null : $"{Space}/{start}",
        EndKey = end is null ? null : $"{Space}/{end}",
        PartitionId = partition,
        Generation = generation
    };

    /// <summary>One node that holds the seal of a move over <c>[m, +inf)</c>, with the parts of the recovery that reach
    /// other nodes under the control of the test.</summary>
    private sealed class Node : IDisposable
    {
        public readonly LeadershipStubRaft Raft = new() { LeadsMeta = false };

        public readonly ProposeOutcomeStubRaft MetaRaft = new();

        public readonly RangeSealStore Seals = new(null, null, NullLogger<IKahuna>.Instance);

        public readonly RangeMapStore Maps;

        public readonly RangeSealGate Gate;

        public readonly RangeMoveRecovery Recovery;

        public readonly ConcurrentQueue<IReadOnlyList<RangeSeal>> Lifts = new();

        /// <summary>Brings the map of the node up to date, as a confirmed read of the meta partition does.</summary>
        public Func<Task<bool>> ConfirmMap = static () => Task.FromResult(true);

        public Func<bool> LiftCommits = static () => true;

        private readonly CancellationTokenSource stopping = new();

        public int Confirmations;

        public Node()
        {
            Maps = new RangeMapStore(
                NodeClock.System, MetaRaft, null, null, NullLogger<IKahuna>.Instance, checkpointEveryMutations: 0,
                indeterminateOutcomeBudget: TimeSpan.FromMilliseconds(50));
            Gate = new RangeSealGate(Seals, Maps);
            Recovery = new RangeMoveRecovery(
                Raft, NodeClock.System, Maps, Seals, Gate,
                new ConfirmedRangeMapAccess(
                    _ =>
                    {
                        Interlocked.Increment(ref Confirmations);
                        return ConfirmMap();
                    },
                    static () => HLCTimestamp.Zero, TimeSpan.Zero),
                (partitionId, seals, _) =>
                {
                    Assert.Equal(Source, partitionId);
                    Lifts.Enqueue(seals);

                    if (!LiftCommits())
                        return Task.FromResult(false);

                    Apply(lifted: seals);
                    return Task.FromResult(true);
                },
                NullLogger<IKahuna>.Instance, stopping.Token);
        }

        public void Apply(IReadOnlyList<RangeSeal>? sealedRanges = null, IReadOnlyList<RangeSeal>? lifted = null)
        {
            RangeSealDeltaMessage delta = new();
            delta.Sealed.AddRange((sealedRanges ?? []).Select(seal => RangeSealStore.ToMessage(seal)));
            delta.Lifted.AddRange((lifted ?? []).Select(seal => RangeSealStore.ToMessage(seal)));

            Assert.True(Seals.Apply(Source, new RaftLog { Id = 1, LogType = ReplicationTypes.RangeSeal, LogData = ReplicationSerializer.Serialize(delta) }));
        }

        public async Task InstallMap(params RangeDescriptor[] descriptors) =>
            Assert.True(await Maps.MutateAsync(_ => [.. descriptors], Ct));

        public void Dispose()
        {
            stopping.Cancel();
            Recovery.Dispose();
            Maps.Dispose();
            stopping.Dispose();
        }
    }

    [Fact]
    public async Task TheSealOfAMoveThatFailed_IsLifted_AfterTheMapIsConfirmed()
    {
        using Node node = new();
        await node.InstallMap(Range(null, null, Source, 1));
        node.Apply([MovedHalf]);

        Assert.True(await node.Recovery.LiftSealsAsync(Source));

        Assert.Equal(1, node.Confirmations);
        Assert.Equal([MovedHalf], Assert.Single(node.Lifts));
        Assert.Empty(node.Seals.Of(Source));
        Assert.False(node.Gate.RefusesKey(Source, $"{Space}/n"));
    }

    [Fact]
    public async Task TheSealOfAMoveThatStillHoldsItsStamp_Stays()
    {
        using Node node = new();
        await node.InstallMap(Range(null, null, Source, 1) with { QuiesceOwner = Move, QuiescedUntil = new(1, 900, 0) });
        node.Apply([MovedHalf]);

        Assert.True(await node.Recovery.LiftSealsAsync(Source));

        Assert.Empty(node.Lifts);
        Assert.Equal(0, node.Confirmations);
        Assert.Equal([MovedHalf], node.Seals.Of(Source));
    }

    [Fact]
    public async Task TheSealOfAMoveThatCutOver_Stays_WhenOnlyTheConfirmedMapShowsTheCutover()
    {
        using Node node = new();
        await node.InstallMap(Range(null, null, Source, 1));
        node.Apply([MovedHalf]);

        node.ConfirmMap = async () =>
        {
            await node.InstallMap(Range(null, "m", Source, 2), Range("m", null, Destination, 2));
            return true;
        };

        Assert.True(await node.Recovery.LiftSealsAsync(Source));

        Assert.Empty(node.Lifts);
        Assert.Equal([MovedHalf], node.Seals.Of(Source));
        Assert.True(node.Gate.RefusesKey(Source, $"{Space}/n"));
    }

    [Fact]
    public async Task ANodeThatCannotConfirmItsMap_LiftsNothing_AndIsAskedAgain()
    {
        using Node node = new();
        await node.InstallMap(Range(null, null, Source, 1));
        node.Apply([MovedHalf]);
        node.ConfirmMap = static () => Task.FromResult(false);

        Assert.False(await node.Recovery.LiftSealsAsync(Source));

        Assert.Empty(node.Lifts);
        Assert.Equal([MovedHalf], node.Seals.Of(Source));
    }

    [Fact]
    public async Task ANodeThatDoesNotLeadTheSource_LiftsNothing()
    {
        using Node node = new();
        await node.InstallMap(Range(null, null, Source, 1));
        node.Apply([MovedHalf]);
        node.Raft.Answer = false;

        Assert.True(await node.Recovery.LiftSealsAsync(Source));

        Assert.Empty(node.Lifts);
        Assert.Equal(0, node.Confirmations);
    }

    [Fact]
    public async Task ARefusal_LiftsTheSeal_AndTriesAgainAfterAFailure()
    {
        using Node node = new();
        await node.InstallMap(Range(null, null, Source, 1));
        node.Apply([MovedHalf]);

        int confirmations = 0;
        int lifts = 0;
        node.ConfirmMap = () => Task.FromResult(Interlocked.Increment(ref confirmations) > 1);
        node.LiftCommits = () => Interlocked.Increment(ref lifts) > 1;

        Assert.True(node.Gate.RefusesKey(Source, $"{Space}/n"));

        await WaitUntilAsync(() => !node.Gate.MayRefuse(Source));
        Assert.Equal(2, node.Lifts.Count);
    }

    [Fact]
    public async Task ReleaseOfTheStampInTheMap_LiftsTheSeal()
    {
        using Node node = new();
        await node.InstallMap(Range(null, null, Source, 1) with { QuiesceOwner = Move, QuiescedUntil = new(1, 900, 0) });
        node.Apply([MovedHalf]);

        await node.InstallMap(Range(null, null, Source, 1));

        await WaitUntilAsync(() => !node.Gate.MayRefuse(Source));
        Assert.Equal([MovedHalf], Assert.Single(node.Lifts));
    }

    [Fact]
    public async Task LeadershipOfTheSource_LiftsTheSeal_OnTheNodeThatTookIt()
    {
        using Node node = new();
        await node.InstallMap(Range(null, null, Source, 1));
        node.Apply([MovedHalf]);

        node.Recovery.OnLeaderChanged(Source, "node2:2070");
        await Task.Delay(50, Ct);
        Assert.Empty(node.Lifts);

        node.Recovery.OnLeaderChanged(Source, node.Raft.LocalEndpoint);
        await WaitUntilAsync(() => !node.Gate.MayRefuse(Source));
    }

    [Fact]
    public async Task ASealFileThatCannotBeRead_StopsNothing_AfterTheMapIsConfirmed()
    {
        string storagePath = Path.Combine(Path.GetTempPath(), "kahuna-rangeseals-" + Guid.NewGuid().ToString("N"));
        Directory.CreateDirectory(storagePath);

        try
        {
            await File.WriteAllBytesAsync(Path.Combine(storagePath, "rangeseals_n1.snapshot"), [0xFF, 0xFF], Ct);

            RangeSealStore seals = new(storagePath, "n1", NullLogger<IKahuna>.Instance);
            using RangeMapStore maps = new(
                NodeClock.System, new ProposeOutcomeStubRaft(), null, null, NullLogger<IKahuna>.Instance, checkpointEveryMutations: 0);
            RangeSealGate gate = new(seals, maps);

            using RangeMoveRecovery recovery = new(
                new LeadershipStubRaft(), NodeClock.System, maps, seals, gate, ConfirmedRangeMapAccess.WithoutMetaLog,
                static (_, _, _) => throw new InvalidOperationException("nothing to lift"), NullLogger<IKahuna>.Instance, Ct);

            Assert.True(gate.RefusesKey(Source, $"{Space}/n"));
            await WaitUntilAsync(() => !gate.RefusesKey(Source, $"{Space}/n"));

            // The keys are served before the file is written again. The write must end before the directory is deleted.
            await WaitUntilAsync(() => !new RangeSealStore(storagePath, "n1", NullLogger<IKahuna>.Instance).Unreadable);
        }
        finally
        {
            Directory.Delete(storagePath, recursive: true);
        }
    }

    // ── stamps ───────────────────────────────────────────────────────────────────

    private static HLCTimestamp In(RangeMapStore maps, ProposeOutcomeStubRaft raft, int milliseconds) =>
        raft.HybridLogicalClock.TrySendOrLocalEvent(raft.GetLocalNodeId()) + milliseconds;

    [Fact]
    public async Task TheMetaLeader_ReleasesTheStampOfAnotherProcess_AndKeepsTheStampOfAMoveThatRunsHere()
    {
        ProposeOutcomeStubRaft raft = new();
        using RangeMapStore maps = new(NodeClock.System, raft, null, null, NullLogger<IKahuna>.Instance, checkpointEveryMutations: 0);

        HLCTimestamp deadMove = new(2, 500, 0);

        Assert.True(await maps.MutateAsync(_ =>
        [
            Range(null, "m", Source, 1) with { QuiesceOwner = deadMove, QuiescedUntil = In(maps, raft, 60_000) },
            Range("m", null, Destination, 1)
        ], Ct));

        Assert.True(await maps.QuiesceRangeAsync(Space, $"{Space}/m", null, Move, In(maps, raft, 60_000), Ct));

        Assert.True(maps.HasAbandonedQuiesce());
        Assert.True(await maps.ReleaseAbandonedQuiescesAsync(Ct));
        Assert.False(maps.HasAbandonedQuiesce());

        Assert.Equal(HLCTimestamp.Zero, maps.Current.Find(Space, $"{Space}/a")!.QuiesceOwner);
        Assert.Equal(HLCTimestamp.Zero, maps.Current.Find(Space, $"{Space}/a")!.QuiescedUntil);
        Assert.Equal(Move, maps.Current.Find(Space, $"{Space}/n")!.QuiesceOwner);
        Assert.Equal(1, maps.Current.Find(Space, $"{Space}/n")!.Generation);
    }

    [Fact]
    public async Task TheMetaLeader_ReleasesTheStampOfItsOwnMove_AfterTheDeadline()
    {
        ProposeOutcomeStubRaft raft = new();
        using RangeMapStore maps = new(NodeClock.System, raft, null, null, NullLogger<IKahuna>.Instance, checkpointEveryMutations: 0);

        Assert.True(await maps.MutateAsync(_ => [Range(null, null, Source, 1)], Ct));
        Assert.True(await maps.QuiesceRangeAsync(Space, $"{Space}/m", null, Move, In(maps, raft, 100), Ct));
        Assert.False(maps.HasAbandonedQuiesce());

        await WaitUntilAsync(maps.HasAbandonedQuiesce);

        Assert.True(await maps.ReleaseAbandonedQuiescesAsync(Ct));
        Assert.Equal(HLCTimestamp.Zero, maps.Current.Find(Space, $"{Space}/n")!.QuiesceOwner);
    }

    [Fact]
    public async Task AStampThatReachesTheMapOfTheMetaLeader_AfterItTookTheLeadership_IsReleased()
    {
        using Node node = new();
        await node.InstallMap(Range(null, null, Source, 1));

        node.Raft.LeadsMeta = true;
        node.Recovery.OnLeaderChanged(RangeMapStore.MetaPartitionId, node.Raft.LocalEndpoint);
        await Task.Delay(50, Ct);

        await node.InstallMap(Range(null, null, Source, 1) with { QuiesceOwner = Move, QuiescedUntil = In(node.Maps, node.MetaRaft, 60_000) });

        await WaitUntilAsync(() => node.Maps.Current.Find(Space, $"{Space}/n")!.QuiesceOwner == HLCTimestamp.Zero);
    }

    [Fact]
    public async Task AStampThatItsOwnMoveCouldNotRelease_IsReleasedByTheMetaLeader()
    {
        using Node node = new();
        node.Raft.LeadsMeta = true;
        await node.InstallMap(Range(null, null, Source, 1));

        Assert.True(await node.Maps.QuiesceRangeAsync(Space, $"{Space}/m", null, Move, In(node.Maps, node.MetaRaft, 60_000), Ct));
        await Task.Delay(50, Ct);
        Assert.Equal(Move, node.Maps.Current.Find(Space, $"{Space}/n")!.QuiesceOwner);

        node.MetaRaft.ProposeStatuses.Enqueue(RaftOperationStatus.NodeIsNotLeader);
        node.MetaRaft.ProposeStatuses.Enqueue(RaftOperationStatus.Success);
        Assert.False(await node.Maps.ReleaseQuiesceAsync(Move, Ct));

        await WaitUntilAsync(() => node.Maps.Current.Find(Space, $"{Space}/n")!.QuiesceOwner == HLCTimestamp.Zero);
    }

    [Fact]
    public async Task ANodeThatDoesNotLeadTheMetaPartition_ReleasesNoStamp()
    {
        using Node node = new();
        await node.InstallMap(Range(null, null, Source, 1) with { QuiesceOwner = Move, QuiescedUntil = In(node.Maps, node.MetaRaft, 60_000) });

        node.Recovery.ReleaseAbandonedStamps();
        await Task.Delay(100, Ct);

        Assert.Equal(Move, node.Maps.Current.Find(Space, $"{Space}/n")!.QuiesceOwner);
    }

    [Fact]
    public async Task AStampWhoseReleaseFailed_IsAnAbandonedOne()
    {
        ProposeOutcomeStubRaft raft = new();
        using RangeMapStore maps = new(
            NodeClock.System, raft, null, null, NullLogger<IKahuna>.Instance, checkpointEveryMutations: 0, indeterminateOutcomeBudget: TimeSpan.FromMilliseconds(50));

        Assert.True(await maps.MutateAsync(_ => [Range(null, null, Source, 1)], Ct));
        Assert.True(await maps.QuiesceRangeAsync(Space, $"{Space}/m", null, Move, In(maps, raft, 60_000), Ct));

        raft.ProposeStatuses.Enqueue(RaftOperationStatus.NodeIsNotLeader);
        Assert.False(await maps.ReleaseQuiesceAsync(Move, Ct));
        Assert.Equal(Move, maps.Current.Find(Space, $"{Space}/n")!.QuiesceOwner);

        Assert.True(maps.HasAbandonedQuiesce());

        raft.ProposeStatuses.Enqueue(RaftOperationStatus.Success);
        Assert.True(await maps.ReleaseAbandonedQuiescesAsync(Ct));
        Assert.Equal(HLCTimestamp.Zero, maps.Current.Find(Space, $"{Space}/n")!.QuiesceOwner);
    }

    // ── copy holds ───────────────────────────────────────────────────────────────

    private static readonly HLCTimestamp Copy = new(1, 400, 0);

    [Fact]
    public async Task ACopyHold_KeepsTheRangeOpen_AndIsNotAbandonedWhileItsMoveRunsHere()
    {
        ProposeOutcomeStubRaft raft = new();
        using RangeMapStore maps = new(NodeClock.System, raft, null, null, NullLogger<IKahuna>.Instance, checkpointEveryMutations: 0);

        Assert.True(await maps.MutateAsync(_ => [Range(null, null, Source, 1)], Ct));
        Assert.True(await maps.HoldRangeForCopyAsync(Space, $"{Space}/m", null, Copy, Ct));

        RangeDescriptor held = maps.Current.Find(Space, $"{Space}/n")!;
        Assert.True(held.IsCopyHold);
        Assert.False(held.IsQuiescedAt($"{Space}/n", In(maps, raft, 0)));
        Assert.Equal(1, held.Generation);

        // It has no deadline, so no amount of time makes it an abandoned one.
        await Task.Delay(50, Ct);
        Assert.False(maps.HasAbandonedQuiesce());
        Assert.True(await maps.ReleaseAbandonedQuiescesAsync(Ct));
        Assert.Equal(Copy, maps.Current.Find(Space, $"{Space}/n")!.QuiesceOwner);

        Assert.True(await maps.ReleaseQuiesceAsync(Copy, Ct));
        Assert.Equal(HLCTimestamp.Zero, maps.Current.Find(Space, $"{Space}/n")!.QuiesceOwner);
        Assert.False(maps.Current.Find(Space, $"{Space}/n")!.IsCopyHold);
    }

    [Fact]
    public async Task TheMetaLeader_ReleasesTheCopyHoldOfAnotherProcess()
    {
        using Node node = new();
        node.Raft.LeadsMeta = true;

        await node.InstallMap(Range(null, null, Source, 1) with { QuiesceOwner = new(2, 500, 0), QuiesceStartKey = $"{Space}/m" });

        await WaitUntilAsync(() => node.Maps.Current.Find(Space, $"{Space}/n")!.QuiesceOwner == HLCTimestamp.Zero);
        Assert.Null(node.Maps.Current.Find(Space, $"{Space}/n")!.QuiesceStartKey);
    }

    [Fact]
    public async Task AQuiesce_TakesThePlaceOfTheCopyHold_OnlyWhileTheMapShowsThatHold()
    {
        ProposeOutcomeStubRaft raft = new();
        using RangeMapStore maps = new(NodeClock.System, raft, null, null, NullLogger<IKahuna>.Instance, checkpointEveryMutations: 0);

        Assert.True(await maps.MutateAsync(_ => [Range(null, null, Source, 1)], Ct));

        // There is no hold yet.
        Assert.False(await maps.QuiesceHeldRangeAsync(Space, $"{Space}/m", null, Move, In(maps, raft, 60_000), Copy, Ct));
        Assert.Equal(HLCTimestamp.Zero, maps.Current.Find(Space, $"{Space}/n")!.QuiesceOwner);

        Assert.True(await maps.HoldRangeForCopyAsync(Space, $"{Space}/m", null, Copy, Ct));
        Assert.True(await maps.QuiesceHeldRangeAsync(Space, $"{Space}/m", null, Move, In(maps, raft, 60_000), Copy, Ct));

        // The end of the copy does not end the quiesce that replaced its hold.
        Assert.True(await maps.ReleaseQuiesceAsync(Copy, Ct));
        RangeDescriptor quiesced = maps.Current.Find(Space, $"{Space}/n")!;
        Assert.Equal(Move, quiesced.QuiesceOwner);
        Assert.False(quiesced.IsCopyHold);
        Assert.True(quiesced.IsQuiescedAt($"{Space}/n", In(maps, raft, 0)));
        Assert.False(maps.HasAbandonedQuiesce());
    }

    /// <summary>Two copies of one range cannot both reach their quiesce, so the second one does not start. A quiesce does
    /// not wait for a copy, and the hold of a process that is gone does not stop a new copy.</summary>
    [Fact]
    public async Task ACopyHold_RefusesASecondCopyOfThisProcess_AndNoOtherMove()
    {
        ProposeOutcomeStubRaft raft = new();
        using RangeMapStore maps = new(NodeClock.System, raft, null, null, NullLogger<IKahuna>.Instance, checkpointEveryMutations: 0);

        HLCTimestamp deadProcess = new(2, 500, 0), second = new(1, 401, 0);

        Assert.True(await maps.MutateAsync(_ => [Range(null, null, Source, 1) with { QuiesceOwner = deadProcess, QuiesceStartKey = $"{Space}/m" }], Ct));
        Assert.True(await maps.HoldRangeForCopyAsync(Space, $"{Space}/m", null, Copy, Ct));

        Assert.False(await maps.HoldRangeForCopyAsync(Space, $"{Space}/p", null, second, Ct));
        Assert.Equal(Copy, maps.Current.Find(Space, $"{Space}/n")!.QuiesceOwner);

        // A merge of the range quiesces it. The split finds its hold gone.
        Assert.True(await maps.QuiesceRangeAsync(Space, null, null, second, In(maps, raft, 60_000), Ct));
        Assert.False(await maps.QuiesceHeldRangeAsync(Space, $"{Space}/m", null, Move, In(maps, raft, 60_000), Copy, Ct));
        Assert.Equal(second, maps.Current.Find(Space, $"{Space}/n")!.QuiesceOwner);

        // A quiesce is closed for every copy.
        Assert.False(await maps.HoldRangeForCopyAsync(Space, $"{Space}/m", null, Copy, Ct));
        Assert.Equal(second, maps.Current.Find(Space, $"{Space}/n")!.QuiesceOwner);
    }
}
