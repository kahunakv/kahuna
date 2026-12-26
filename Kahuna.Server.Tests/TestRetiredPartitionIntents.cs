using Kahuna.Server.KeyValues;
using Kahuna.Server.KeyValues.Ranges;
using Kahuna.Server.KeyValues.Transactions;
using Kahuna.Server.KeyValues.Transactions.Data;
using Kahuna.Server.Replication;
using Kahuna.Server.Time;
using Kahuna.Shared.KeyValue;
using Kommander.Data;
using Kommander.System;
using Kommander.Time;
using Microsoft.Extensions.Logging.Abstractions;

namespace Kahuna.Server.Tests;

/// <summary>
/// A merge retires its source partition. A replica that did not apply the end of the source's log can hold an intent
/// whose settle it never gets. These tests cover how a node drops the intents that only a retired log carried, refuses
/// the prepares that the retired log delivers later, still applies its settles, and decides which partitions are retired.
/// </summary>
public sealed class TestRetiredPartitionIntents : IDisposable
{
    private const int Survivor = 1;

    private const int Retired = 3;

    private readonly string dir = Path.Combine(Path.GetTempPath(), "kahuna-retired-intents-" + Guid.NewGuid().ToString("N"));

    public TestRetiredPartitionIntents() => Directory.CreateDirectory(dir);

    public void Dispose()
    {
        try { Directory.Delete(dir, recursive: true); } catch { /* best effort */ }
    }

    private static HLCTimestamp Ts(long physical) => new(0, physical, 0);

    private static PreparedIntent MakeIntent(string key, long txPhysical) => new(
        TransactionId: Ts(txPhysical), Epoch: 1, Key: key,
        ManifestHash: 0, RecordAnchorKey: key,
        CommitTimestamp: Ts(txPhysical + 1),
        State: KeyValueState.Set, Value: [1], Bucket: null,
        Revision: 1, Expires: HLCTimestamp.Zero, NoRevision: false,
        BaseRevision: PreparedIntent.UnknownBaseRevision, BaseState: KeyValueState.Undefined,
        RecoveryDeadline: HLCTimestamp.Zero, Resolution: PreparedIntentResolution.Pending);

    private static RaftLog Log(params PreparedIntentCommand[] commands) =>
        new() { LogType = ReplicationTypes.PreparedIntent, LogData = [.. PreparedIntentStore.SerializeDelta(commands)] };

    private static bool Prepare(PreparedIntentStore store, int partitionId, PreparedIntent intent) =>
        store.Replicate(partitionId, Log(new PrepareIntentCommand(intent)));

    private static RaftPartitionRange Range(int partitionId) => new()
    {
        PartitionId = partitionId,
        State = RaftPartitionState.Active
    };

    private static async Task WaitUntil(Func<bool> predicate, int timeoutMs = 10_000)
    {
        using CancellationTokenSource timeout = new(timeoutMs);

        while (!predicate())
            await Task.Delay(10, timeout.Token);
    }

    // ── the store ────────────────────────────────────────────────────────────────

    [Fact]
    public void RetireCarriers_DropsOnlyTheIntentsThatTheRetiredLogCarried()
    {
        PreparedIntentStore store = new();

        PreparedIntent stale = MakeIntent("m/stale", 1_000);
        PreparedIntent survivor = MakeIntent("m/survivor", 1_100);
        PreparedIntent handedOff = MakeIntent("m/handed-off", 1_200);

        Assert.True(Prepare(store, Retired, stale));
        Assert.True(Prepare(store, Survivor, survivor));

        // The merge's hand-off delivers the prepare again through the survivor's log, so both logs carry it.
        Assert.True(Prepare(store, Retired, handedOff));
        Assert.True(Prepare(store, Survivor, handedOff));

        Assert.Equal(1, store.RetireCarriers([Retired]));

        Assert.Null(store.Get(stale.Key));
        Assert.NotNull(store.Get(survivor.Key));
        Assert.NotNull(store.Get(handedOff.Key));
        Assert.Equal<int>([Retired], store.RetiredCarrierPartitions());

        // A partition that is retired already is skipped.
        Assert.Equal(0, store.RetireCarriers([Retired]));
    }

    [Fact]
    public void RetireCarriers_DropsTheCoveredAndTheVisibleIntentOfTheRetiredLog_AndKeepsTheOtherLogsIntent()
    {
        PreparedIntentStore store = new();

        // The intent of the retired log is the older one, so the survivor's intent is visible and covers it.
        Assert.True(Prepare(store, Retired, MakeIntent("m/a", 1_000)));
        Assert.True(Prepare(store, Survivor, MakeIntent("m/a", 2_000)));

        // The intent of the retired log is the newer one, so it is visible and covers the survivor's intent.
        Assert.True(Prepare(store, Survivor, MakeIntent("m/b", 2_500)));
        Assert.True(Prepare(store, Retired, MakeIntent("m/b", 3_000)));

        Assert.Equal(2, store.CoveredIntentCount);

        Assert.Equal(2, store.RetireCarriers([Retired]));

        Assert.Equal(0, store.CoveredIntentCount);
        Assert.Equal(Ts(2_000), store.Get("m/a")!.TransactionId);
        Assert.Equal(Ts(2_500), store.Get("m/b")!.TransactionId);
    }

    [Fact]
    public void APrepareOfARetiredLog_InstallsNothing_AndASettleOfThatLogStillApplies()
    {
        PreparedIntentStore store = new();

        PreparedIntent handedOff = MakeIntent("m/handed-off", 1_000);
        Assert.True(Prepare(store, Retired, handedOff));
        Assert.True(Prepare(store, Survivor, handedOff));

        Assert.Equal(0, store.RetireCarriers([Retired]));

        // A prepare that the retired log delivers late installs nothing, on a follower and on the leader, which answers
        // its proposer that the prepare was refused. The same prepare through a live log installs.
        PreparedIntent late = MakeIntent("m/late", 2_000);
        Prepare(store, Retired, late);
        Assert.Null(store.Get(late.Key));

        Assert.False(store.ApplyCommandsAckPrepares(Retired, 10, 0, HLCTimestamp.Zero, [new PrepareIntentCommand(late)], out bool carriedPrepare));
        Assert.True(carriedPrepare);
        Assert.Null(store.Get(late.Key));

        Assert.True(Prepare(store, Survivor, late));
        Assert.NotNull(store.Get(late.Key));

        // A settle that the retired log delivers late still applies to the intent of its own transaction.
        Assert.True(store.Replicate(Retired, Log(new ResolveIntentCommand(handedOff.TransactionId, handedOff.Epoch, handedOff.Key, Commit: true))));
        Assert.True(store.Replicate(Retired, Log(new RemoveIntentCommand(handedOff.TransactionId, handedOff.Epoch, handedOff.Key))));

        Assert.Null(store.Get(handedOff.Key));
        Assert.True(store.TryGetLedgerHead(Retired, handedOff.Key, out _, out _, out _));
    }

    [Fact]
    public void AnIntentImportedForARetiredLog_InstallsNothing()
    {
        PreparedIntentStore store = new();
        store.RetireCarriers([Retired]);

        PreparedIntent intent = MakeIntent("m/imported", 1_000);

        store.ImportIntents([intent], Retired);
        Assert.Null(store.Get(intent.Key));

        store.ImportIntents([intent], Survivor);
        Assert.NotNull(store.Get(intent.Key));
    }

    [Fact]
    public void AfterARestart_TheReloadedIntentOfARetiredLog_IsDroppedAgain()
    {
        PreparedIntentStore live = new(dir, "rev", null);

        // After the merge the key routes to the survivor, so the survivor's snapshot writes the intent, with the
        // retired log as its carrier.
        live.AttachPartitionResolver(_ => Survivor);

        PreparedIntent stale = MakeIntent("m/stale", 1_000);
        Assert.True(Prepare(live, Retired, stale));
        Assert.True(live.PersistSnapshot(Survivor));

        PreparedIntentStore restarted = new(dir, "rev", null);
        restarted.AttachPartitionResolver(_ => Survivor);

        // The file brings the intent back, and the first sweep after the start drops it again.
        Assert.NotNull(restarted.Get(stale.Key));
        Assert.Equal(1, restarted.RetireCarriers([Retired]));
        Assert.Null(restarted.Get(stale.Key));

        // The next checkpoint of the survivor no longer writes it.
        Assert.True(restarted.PersistSnapshot(Survivor));
        Assert.Null(new PreparedIntentStore(dir, "rev", null).Get(stale.Key));
    }

    // ── which partitions are retired ─────────────────────────────────────────────

    [Fact]
    public void Sweep_RetiresThePartitionsTheRangeMapListsAndThoseKommanderRemoved()
    {
        // Kommander allocated ids 1 to 5 and lists 1, 2 and 5: it removed 3 and 4. The range map still lists 4.
        PeerGuardStubRaft raft = new()
        {
            PartitionMap = [Range(1), Range(2), Range(5)],
            NextPartitionId = 6
        };

        RangeMapStore rangeMap = new(NodeClock.System, raft, null, null, NullLogger<IKahuna>.Instance);
        rangeMap.CommitState(new RangeMap([], [4]));

        PreparedIntentStore store = new();
        Assert.True(Prepare(store, 3, MakeIntent("m/three", 1_000)));
        Assert.True(Prepare(store, 5, MakeIntent("m/five", 1_100)));

        // The construction sweeps the maps the node already holds.
        using RetiredPartitionIntentSweep sweep = new(raft, rangeMap, store, NullLogger<IKahuna>.Instance);

        Assert.Equal<int>([3, 4], sweep.RetiredPartitions().Distinct().Order());
        Assert.Equal<int>([3, 4], store.RetiredCarrierPartitions());
        Assert.Null(store.Get("m/three"));
        Assert.NotNull(store.Get("m/five"));
    }

    [Fact]
    public void Sweep_UsesOnlyTheRangeMap_BeforeKommanderHoldsACommittedMap()
    {
        PeerGuardStubRaft raft = new()
        {
            PartitionMap = [Range(1), Range(5)],
            NextPartitionId = 6,
            IsInitialized = false
        };

        RangeMapStore rangeMap = new(NodeClock.System, raft, null, null, NullLogger<IKahuna>.Instance);
        rangeMap.CommitState(new RangeMap([], [4]));

        using RetiredPartitionIntentSweep sweep = new(raft, rangeMap, new PreparedIntentStore(), NullLogger<IKahuna>.Instance);

        Assert.Equal<int>([4], sweep.RetiredPartitions());

        // Initialized, but with no committed map Kommander lists only the partitions this node hosts.
        raft.IsInitialized = true;
        raft.PartitionMap = [];

        Assert.Equal<int>([4], sweep.RetiredPartitions());
    }

    [Fact]
    public async Task Sweep_RunsAfterEachMapChange()
    {
        PeerGuardStubRaft raft = new()
        {
            PartitionMap = [Range(1), Range(2), Range(3)],
            NextPartitionId = 4
        };

        RangeMapStore rangeMap = new(NodeClock.System, raft, null, null, NullLogger<IKahuna>.Instance);
        PreparedIntentStore store = new();

        Assert.True(Prepare(store, 2, MakeIntent("m/two", 1_000)));
        Assert.True(Prepare(store, 3, MakeIntent("m/three", 1_100)));

        using RetiredPartitionIntentSweep sweep = new(raft, rangeMap, store, NullLogger<IKahuna>.Instance);
        Assert.Empty(store.RetiredCarrierPartitions());

        // A merge's cutover lists the retired partition in the range map.
        rangeMap.CommitState(new RangeMap([], [3]));
        await WaitUntil(() => store.Get("m/three") is null);

        // Kommander removes another partition, and the range map no longer lists either.
        raft.PartitionMap = [Range(1)];
        rangeMap.CommitState(new RangeMap([]));
        raft.RaisePartitionMapChanged();
        await WaitUntil(() => store.Get("m/two") is null);

        Assert.Equal<int>([2, 3], store.RetiredCarrierPartitions());
    }
}
