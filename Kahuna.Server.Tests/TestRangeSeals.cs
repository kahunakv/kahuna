using System.Text;
using Kahuna.Server.KeyValues.Ranges;
using Kahuna.Server.Replication;
using Kahuna.Server.Replication.Protos;
using Kahuna.Shared.KeyValue;
using Kommander.Data;
using Kommander.Time;
using Microsoft.Extensions.Logging.Abstractions;

namespace Kahuna.Server.Tests;

/// <summary>
/// The seals that range moves leave in the log of a source partition: how the store applies them and keeps them across a
/// restart, and which keys and intervals the leader of the partition must refuse because of them.
/// </summary>
public sealed class TestRangeSeals : BaseCluster, IDisposable
{
    private const string Space = "t:s";

    private const int Source = 3;

    private const int Destination = 7;

    private readonly string storagePath = Path.Combine(Path.GetTempPath(), "kahuna-rangeseals-" + Guid.NewGuid().ToString("N"));

    public TestRangeSeals() => Directory.CreateDirectory(storagePath);

    public void Dispose()
    {
        try { Directory.Delete(storagePath, recursive: true); } catch { /* best-effort temp cleanup */ }
    }

    private static HLCTimestamp Move(long id) => new(1, id, 0);

    private static RangeSeal Seal(string? start, string? end, long generation, long move = 1) =>
        new(Space, start is null ? null : $"{Space}/{start}", end is null ? null : $"{Space}/{end}", generation, Move(move));

    private static RaftLog Entry(RangeSeal[]? sealedRanges = null, RangeSeal[]? lifted = null)
    {
        RangeSealDeltaMessage delta = new();
        delta.Sealed.AddRange((sealedRanges ?? []).Select(seal => RangeSealStore.ToMessage(seal)));
        delta.Lifted.AddRange((lifted ?? []).Select(seal => RangeSealStore.ToMessage(seal)));

        return new RaftLog { Id = 1, LogType = ReplicationTypes.RangeSeal, LogData = ReplicationSerializer.Serialize(delta) };
    }

    private RangeSealStore Store(bool durable = false) =>
        new(durable ? storagePath : null, durable ? "n1" : null, NullLogger<IKahuna>.Instance);

    private string StoreFile => Path.Combine(storagePath, "rangeseals_n1.snapshot");

    private static RangeDescriptor Range(string? start, string? end, int partition, long generation) => new()
    {
        KeySpace = Space,
        StartKey = start is null ? null : $"{Space}/{start}",
        EndKey = end is null ? null : $"{Space}/{end}",
        PartitionId = partition,
        Generation = generation
    };

    private static async Task<RangeMapStore> Maps(params RangeDescriptor[] descriptors)
    {
        RangeMapStore maps = new(
            Kahuna.Server.Time.NodeClock.System, new ProposeOutcomeStubRaft(), null, null, NullLogger<IKahuna>.Instance, checkpointEveryMutations: 0);

        Assert.True(await maps.MutateAsync(_ => [.. descriptors], TestContext.Current.CancellationToken));
        return maps;
    }

    // ── store ────────────────────────────────────────────────────────────────────

    [Fact]
    public void ASeal_IsAppliedOnce_AndItsLiftRemovesOnlyTheSealOfThatMove()
    {
        RangeSealStore store = Store();
        RangeSeal first = Seal("m", "t", 2, move: 1);
        RangeSeal second = Seal("t", null, 3, move: 2);

        Assert.True(store.Apply(Source, Entry([first])));
        Assert.True(store.Apply(Source, Entry([first])));
        Assert.True(store.Apply(Source, Entry([second])));

        Assert.Equal([first, second], store.Of(Source));
        Assert.Empty(store.Of(Destination));
        Assert.Equal([Source], store.SealedPartitions);

        // Another move, or another interval of the same move, names no seal of the store.
        Assert.True(store.Apply(Source, Entry(lifted: [Seal("m", "t", 2, move: 9), Seal("m", null, 2, move: 1)])));
        Assert.Equal([first, second], store.Of(Source));

        Assert.True(store.Apply(Source, Entry(lifted: [first])));
        Assert.True(store.Apply(Source, Entry(lifted: [first])));
        Assert.Equal([second], store.Of(Source));

        Assert.True(store.Apply(Source, Entry(lifted: [second])));
        Assert.Empty(store.Of(Source));
        Assert.Empty(store.SealedPartitions);
    }

    [Fact]
    public void ANewSeal_RemovesTheSealsItContains_AndNoOther()
    {
        RangeSealStore store = Store();
        RangeSeal inside = Seal("n", "q", 2, move: 1);
        RangeSeal outside = Seal("a", "n", 2, move: 2);
        RangeSeal higher = Seal("o", "p", 9, move: 3);
        RangeSeal wide = Seal("m", null, 5, move: 4);

        Assert.True(store.Apply(Source, Entry([inside, outside, higher])));
        Assert.True(store.Apply(Source, Entry([wide])));

        Assert.Equal([outside, higher, wide], store.Of(Source));
    }

    [Fact]
    public void TheSeals_AreReadBackAfterARestart_AndAForgottenPartitionStaysGone()
    {
        RangeSeal seal = Seal("m", null, 2);
        RangeSeal unbounded = new("t:other", null, null, 4, Move(5));

        RangeSealStore store = Store(durable: true);
        Assert.True(store.Apply(Source, Entry([seal])));
        Assert.True(store.Apply(Destination, Entry([unbounded])));

        RangeSealStore reopened = Store(durable: true);
        Assert.False(reopened.Unreadable);
        Assert.Equal([seal], reopened.Of(Source));
        Assert.Equal([unbounded], reopened.Of(Destination));

        reopened.Forget(Source);

        Assert.Empty(Store(durable: true).Of(Source));
        Assert.Equal([unbounded], Store(durable: true).Of(Destination));
    }

    [Fact]
    public void AnEntryWhoseFileWriteFails_IsInForce_AndIsNotCertified()
    {
        RangeSealStore store = Store(durable: true);
        Directory.Delete(storagePath, recursive: true);

        Assert.False(store.Apply(Source, Entry([Seal("m", null, 2)])));
        Assert.Single(store.Of(Source));

        // The entry arrives again when the storage works.
        Directory.CreateDirectory(storagePath);
        Assert.True(store.Apply(Source, Entry([Seal("m", null, 2)])));
        Assert.Single(Store(durable: true).Of(Source));
    }

    [Fact]
    public void AnEntryThatCannotBeRead_IsNotCertified()
    {
        RangeSealStore store = Store();

        Assert.False(store.Apply(Source, new RaftLog { Id = 1, LogType = ReplicationTypes.RangeSeal, LogData = [0xFF, 0xFF, 0xFF] }));
        Assert.Empty(store.Of(Source));
    }

    [Fact]
    public async Task AFileThatCannotBeRead_RefusesEachKey_UntilTheMapIsConfirmed()
    {
        await File.WriteAllBytesAsync(StoreFile, [0xFF, 0xFF, 0xFF], TestContext.Current.CancellationToken);

        RangeSealStore store = Store(durable: true);
        RangeSealGate gate = new(store, await Maps(Range(null, null, Source, 1)));
        List<int> refused = [];
        gate.Refused = refused.Add;

        Assert.True(store.Unreadable);
        Assert.True(gate.RefusesKey(Source, $"{Space}/a"));
        Assert.True(gate.RefusesInterval(Source, Space, null, null, endInclusive: false));
        Assert.True(gate.RefusesWrite(Source, $"{Space}/a", 1));
        Assert.Equal([Source, Source, Source], refused);

        store.MarkMapConfirmed();

        Assert.False(gate.RefusesKey(Source, $"{Space}/a"));
        Assert.False(Store(durable: true).Unreadable);
    }

    public enum FileWriter
    {
        Entry,

        Snapshot,

        ForgottenPartition
    }

    /// <summary>
    /// A replay, a snapshot or a lost partition writes the file again before the map is confirmed. The new file can be
    /// read, but the lost seals are not in it, so a restart must still refuse each key. The seals that arrived after the
    /// loss are kept.
    /// </summary>
    [Theory]
    [InlineData(FileWriter.Entry)]
    [InlineData(FileWriter.Snapshot)]
    [InlineData(FileWriter.ForgottenPartition)]
    public async Task AFileWrittenAfterTheLoss_StillRefusesEachKeyAfterARestart_UntilTheMapIsConfirmed(FileWriter writer)
    {
        await File.WriteAllBytesAsync(StoreFile, [0xFF, 0xFF, 0xFF], TestContext.Current.CancellationToken);

        RangeSeal kept = Seal("m", null, 2);
        RangeSealStore store = Store(durable: true);

        switch (writer)
        {
            case FileWriter.Entry:
                Assert.True(store.Apply(Source, Entry([kept])));
                break;

            case FileWriter.Snapshot:
                RangeSealStore sender = Store();
                Assert.True(sender.Apply(Source, Entry([kept])));
                store.Install(Source, sender.Export(Source));
                break;

            case FileWriter.ForgottenPartition:
                Assert.True(store.Apply(Source, Entry([kept])));
                Assert.True(store.Apply(Destination, Entry([Seal("a", "c", 1)])));
                store.Forget(Destination);
                break;
        }

        Assert.True(store.Unreadable);

        // Two restarts, because the second one reads a file that a node with the loss wrote.
        for (int restart = 0; restart < 2; restart++)
        {
            store = Store(durable: true);
            RangeSealGate gate = new(store, await Maps(Range(null, null, Source, 1)));

            Assert.True(store.Unreadable);
            Assert.Equal([kept], store.Of(Source));
            Assert.Empty(store.Of(Destination));
            Assert.True(gate.RefusesKey(Source, $"{Space}/a"));
            Assert.True(gate.RefusesKey(Destination, $"{Space}/a"));

            Assert.True(store.Apply(Source, Entry([kept])));
        }

        store.MarkMapConfirmed();

        RangeSealStore confirmed = Store(durable: true);
        Assert.False(confirmed.Unreadable);
        Assert.Equal([kept], confirmed.Of(Source));
    }

    [Fact]
    public void ASnapshot_ReplacesTheSealsOfItsPartition_AndOfNoOther()
    {
        RangeSealStore sender = Store();
        RangeSeal carried = Seal("m", null, 2);
        Assert.True(sender.Apply(Source, Entry([carried])));

        RangeSealStore receiver = Store(durable: true);
        Assert.True(receiver.Apply(Source, Entry([Seal("a", "c", 1, move: 8)])));
        Assert.True(receiver.Apply(Destination, Entry([Seal("a", "c", 1, move: 8)])));

        receiver.Install(Source, sender.Export(Source));

        Assert.Equal([carried], receiver.Of(Source));
        Assert.Single(receiver.Of(Destination));
        Assert.Equal([carried], Store(durable: true).Of(Source));

        // A snapshot of a partition with no seal removes the seals the receiver had.
        receiver.Install(Destination, sender.Export(Destination));
        Assert.Empty(receiver.Of(Destination));
    }

    // ── gate ─────────────────────────────────────────────────────────────────────

    [Fact]
    public async Task AMapOlderThanTheMove_DoesNotServeTheMovedKeys_AndServesTheOthers()
    {
        RangeSealStore store = Store();
        RangeSealGate gate = new(store, await Maps(Range(null, null, Source, 1)));

        Assert.False(gate.MayRefuse(Source));
        Assert.False(gate.RefusesKey(Source, $"{Space}/n"));

        Assert.True(store.Apply(Source, Entry([Seal("m", "t", 2)])));

        Assert.True(gate.MayRefuse(Source));
        Assert.False(gate.MayRefuse(Destination));

        Assert.False(gate.RefusesKey(Source, $"{Space}/l"));
        Assert.True(gate.RefusesKey(Source, $"{Space}/m"));
        Assert.True(gate.RefusesKey(Source, $"{Space}/s"));
        Assert.False(gate.RefusesKey(Source, $"{Space}/t"));
        Assert.False(gate.RefusesKey(Source, "t:x/n"));
        Assert.False(gate.RefusesKey(Source, "nospace"));
        Assert.False(gate.RefusesKey(Destination, $"{Space}/n"));
    }

    [Fact]
    public async Task AMapWithTheMove_RefusesTheMovedKeysOnTheSource_AndARangeThatCameBackIsServed()
    {
        RangeSealStore store = Store();
        Assert.True(store.Apply(Source, Entry([Seal("m", null, 2)])));

        RangeMapStore maps = await Maps(Range(null, "m", Source, 2), Range("m", null, Destination, 2));
        RangeSealGate gate = new(store, maps);

        Assert.False(gate.RefusesKey(Source, $"{Space}/a"));
        Assert.True(gate.RefusesKey(Source, $"{Space}/n"));

        // A merge gives the interval back to the source with a higher generation. The seal of the split stays.
        Assert.True(await maps.MutateAsync(_ => [Range(null, null, Source, 3)], TestContext.Current.CancellationToken));

        Assert.False(gate.RefusesKey(Source, $"{Space}/n"));
        Assert.False(gate.RefusesInterval(Source, Space, null, null, endInclusive: false));
    }

    [Theory]
    // An interval that touches no sealed key.
    [InlineData(null, "m", false, false)]
    [InlineData("t", null, false, false)]
    [InlineData("a", "b", true, false)]
    // An interval that reads at least one.
    [InlineData(null, "m", true, true)]
    [InlineData("s", null, false, true)]
    [InlineData(null, null, false, true)]
    [InlineData("n", "o", false, true)]
    public async Task AnInterval_IsRefused_WhenItReadsASealedKey(string? start, string? end, bool endInclusive, bool refused)
    {
        RangeSealStore store = Store();
        Assert.True(store.Apply(Source, Entry([Seal("m", "t", 2)])));

        RangeSealGate gate = new(store, await Maps(Range(null, null, Source, 1)));

        Assert.Equal(refused, gate.RefusesInterval(
            Source, Space, start is null ? null : $"{Space}/{start}", end is null ? null : $"{Space}/{end}", endInclusive));
        Assert.False(gate.RefusesInterval(Source, "t:x", null, null, endInclusive: false));
        Assert.False(gate.RefusesInterval(Destination, Space, null, null, endInclusive: false));
    }

    [Fact]
    public async Task AnInterval_IsRefused_WhenOnlyAPartOfItIsBackOnTheSource()
    {
        RangeSealStore store = Store();
        Assert.True(store.Apply(Source, Entry([Seal("m", null, 2)])));

        RangeSealGate gate = new(store, await Maps(
            Range(null, "m", Source, 2), Range("m", "p", Source, 3), Range("p", null, Destination, 3)));

        Assert.False(gate.RefusesInterval(Source, Space, $"{Space}/a", $"{Space}/p", endInclusive: false));
        Assert.True(gate.RefusesInterval(Source, Space, $"{Space}/a", $"{Space}/p", endInclusive: true));
        Assert.True(gate.RefusesInterval(Source, Space, null, null, endInclusive: false));
    }

    [Fact]
    public async Task AWrite_IsJudgedByTheGenerationItWasAdmittedUnder()
    {
        RangeSealStore store = Store();
        Assert.True(store.Apply(Source, Entry([Seal("m", null, 2)])));

        // The map already shows the range back on the source. The write was admitted before the move.
        RangeSealGate gate = new(store, await Maps(Range(null, null, Source, 3)));

        Assert.True(gate.RefusesWrite(Source, $"{Space}/n", admittedGeneration: 1));
        Assert.False(gate.RefusesWrite(Source, $"{Space}/n", admittedGeneration: 2));
        Assert.False(gate.RefusesWrite(Source, $"{Space}/n", admittedGeneration: 3));
        Assert.False(gate.RefusesWrite(Source, $"{Space}/a", admittedGeneration: 1));
    }

    [Fact]
    public async Task OnlyASealWhoseMoveCutOver_IsExplainedByTheMap()
    {
        RangeSealStore store = Store();
        RangeSeal seal = Seal("m", null, 2);
        Assert.True(store.Apply(Source, Entry([seal])));

        RangeMapStore maps = await Maps(Range(null, null, Source, 1));
        RangeSealGate gate = new(store, maps);

        Assert.Equal([seal], gate.Unexplained(Source, maps.Current));

        // A split of the range at another key raises the generation of its parts, and neither part left the source.
        Assert.True(await maps.MutateAsync(_ => [Range(null, "m", Source, 2), Range("m", null, Destination, 2)], TestContext.Current.CancellationToken));
        Assert.Empty(gate.Unexplained(Source, maps.Current));

        Assert.True(await maps.MutateAsync(_ => [Range(null, null, Source, 3)], TestContext.Current.CancellationToken));
        Assert.Empty(gate.Unexplained(Source, maps.Current));

        // The key space is gone from the map: nothing places the interval.
        Assert.True(await maps.MutateAsync(_ => [], TestContext.Current.CancellationToken));
        Assert.Equal([seal], gate.Unexplained(Source, maps.Current));
    }

    // ── node ─────────────────────────────────────────────────────────────────────

    /// <summary>The seal of a split is there after a restart: from its own file, and from the log of the source when the
    /// file is lost.</summary>
    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task ARestartedNode_HasTheSealOfASplit(bool fileIsLost)
    {
        CancellationToken ct = TestContext.Current.CancellationToken;
        string wal = Path.Combine(storagePath, "wal");
        Directory.CreateDirectory(wal);

        EmbeddedKahunaOptions Options() => new()
        {
            TimerInitialDelay = TimeSpan.FromMilliseconds(50),
            InitialPartitions = 4,
            Storage = "sqlite",
            StoragePath = storagePath,
            StorageRevision = "n1",
            WalStorage = "sqlite",
            WalPath = wal,
            WalRevision = "n1"
        };

        const string stayed = $"{Space}/a";
        const string moved = $"{Space}/n";
        RangeSeal seal;

        await using (EmbeddedKahunaNode node = new(Options()))
        {
            await node.StartAsync(ct);
            KahunaManager kahuna = (KahunaManager)node.Kahuna;
            kahuna.RegisterKeyRange(Space);

            await WaitUntilAsync(() => kahuna.RangeMapStore.MutateAsync(_ => [Range(null, null, Source, 1)], ct), timeoutMs: 30_000);

            await Set(kahuna, stayed, ct);
            await Set(kahuna, moved, ct);

            await WaitUntilAsync(
                async () => (await kahuna.ForceSplitAtKeyAsync(Space, $"{Space}/m", duringQuiesce: null, ct)).IsSuccess, timeoutMs: 60_000);

            seal = Assert.Single(kahuna.KeyValues.RangeSealsOf(Source));
            Assert.Equal((Space, $"{Space}/m", null, 2L), (seal.KeySpace, seal.StartKey, seal.EndKey, seal.Generation));
        }

        Assert.True(File.Exists(StoreFile));

        if (fileIsLost)
            File.Delete(StoreFile);

        await using (EmbeddedKahunaNode restarted = new(Options()))
        {
            await restarted.StartAsync(ct);
            KahunaManager kahuna = (KahunaManager)restarted.Kahuna;

            await WaitUntilAsync(() => kahuna.KeyValues.RangeSealsOf(Source).Length == 1, timeoutMs: 30_000);
            Assert.Equal(seal, kahuna.KeyValues.RangeSealsOf(Source)[0]);

            Assert.Equal("value", await Read(kahuna, stayed, ct));
            Assert.Equal("value", await Read(kahuna, moved, ct));
            Assert.Equal(seal, Assert.Single(kahuna.KeyValues.RangeSealsOf(Source)));
        }
    }

    private static async Task Set(KahunaManager kahuna, string key, CancellationToken ct)
    {
        KeyValueWriteAnswer answer = await RetryOnMustRetryAsync(
            () => kahuna.LocateAndTrySetKeyValue(
                HLCTimestamp.Zero, key, "value"u8.ToArray(), null, -1, KeyValueFlags.Set, 0, KeyValueDurability.Persistent, ct),
            static r => r.Type, timeoutMs: 30_000);

        Assert.Equal(KeyValueResponseType.Set, answer.Type);
    }

    private static async Task<string> Read(KahunaManager kahuna, string key, CancellationToken ct)
    {
        (KeyValueResponseType type, Kahuna.Server.KeyValues.ReadOnlyKeyValueEntry? entry) = await RetryOnMustRetryAsync(
            () => kahuna.LocateAndTryGetValue(HLCTimestamp.Zero, key, -1, HLCTimestamp.Zero, KeyValueDurability.Persistent, ct).AsTask(),
            static r => r.Item1, timeoutMs: 30_000);

        Assert.Equal(KeyValueResponseType.Get, type);
        return Encoding.UTF8.GetString(entry!.Value!);
    }
}
