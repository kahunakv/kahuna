using Kahuna.Server.KeyValues;
using Kahuna.Server.KeyValues.Transactions;
using Kahuna.Server.KeyValues.Transactions.Data;
using Kahuna.Server.KeyValues.Writes;
using Kahuna.Shared.KeyValue;
using Kommander.Time;

namespace Kahuna.Server.Tests;

/// <summary>
/// Unit tests for <see cref="DurableFinalizeInputBuilder"/> — the freeze that turns a transaction's modified keys
/// and staged values into a <see cref="DurableFinalizeInput"/>: all-persistent gating, anchor + manifest,
/// per-partition grouping, delete-vs-set state derivation, the lossless-or-fall-back guard, and the dispatch
/// fences each partition group carries (every key-range key, and one key per hash space, at that key's own
/// generation).
/// </summary>
public sealed class TestDurableFinalizeInputBuilder
{
    private static HLCTimestamp Ts(long l) => new(0, l, 0);

    private static readonly HLCTimestamp TxId = Ts(1000);
    private const long Epoch = 1;
    private static readonly HLCTimestamp CommitTs = Ts(1100);
    private static readonly HLCTimestamp Deadline = Ts(31100);

    // Deterministic key→partition mapping for the tests: every key resolves at generation 7 through the
    // whole-space key-range descriptor of its own space.
    private static DurableKeyRoute Locate(string key) => new(key.StartsWith("idx/", StringComparison.Ordinal) ? 8 : 5, 7L, RangeStartKey: null, IsKeyRange: true);

    private static bool Build(
        (string, KeyValueDurability)[] modifiedKeys,
        Dictionary<string, StagedValue> staged,
        string anchor,
        Func<string, DurableKeyRoute> locate,
        out DurableFinalizeInput? input) =>
        DurableFinalizeInputBuilder.TryBuild(TxId, Epoch, "coord", anchor, CommitTs, Deadline, modifiedKeys, staged, locate, out input);

    private static bool Build(
        (string, KeyValueDurability)[] modifiedKeys,
        Dictionary<string, StagedValue> staged,
        string anchor,
        out DurableFinalizeInput? input) =>
        DurableFinalizeInputBuilder.TryBuild(TxId, Epoch, "coord", anchor, CommitTs, Deadline, modifiedKeys, staged, Locate, out input);

    private static StagedValue Set(long revision, byte[] value) => new(value, KeyValueState.Set, revision, ExpiresMs: 0, NoRevision: false);

    private static StagedValue SetNoRev(long revision, byte[] value) => new(value, KeyValueState.Set, revision, ExpiresMs: 0, NoRevision: true);
    private static StagedValue Delete(long revision) => new(null, KeyValueState.Deleted, revision, ExpiresMs: 0, NoRevision: false);

    [Fact]
    public void SinglePersistentKey_Builds()
    {
        bool ok = Build(
            [("acct/1", KeyValueDurability.Persistent)],
            new() { ["acct/1"] = Set(3, [9]) },
            "acct/1", out DurableFinalizeInput? input);

        Assert.True(ok);
        Assert.NotNull(input);
        Assert.Equal("acct/1", input!.RecordAnchorKey);
        Assert.Equal(5, input.AnchorPartitionId);
        Assert.Equal(7L, input.AnchorGeneration); // the descriptor generation captured at freeze, for the dispatch re-fence
        Assert.Single(input.Partitions);
        // The one key is the group's only fence, at the generation it resolved to.
        Assert.Equal(new RangeFence("acct/1", 7L), Assert.Single(input.Partitions[0].Fences));
        Assert.Equal(KeyValueState.Set, input.Partitions[0].Intents[0].State);
        Assert.Equal(3, input.Partitions[0].Intents[0].Revision);
    }

    [Fact]
    public void MultiKey_GroupsByPartition()
    {
        bool ok = Build(
            [("acct/1", KeyValueDurability.Persistent), ("idx/name/bob", KeyValueDurability.Persistent)],
            new() { ["acct/1"] = Set(1, [1]), ["idx/name/bob"] = Set(1, [2]) },
            "acct/1", out DurableFinalizeInput? input);

        Assert.True(ok);
        Assert.Equal(2, input!.Partitions.Count);
        Assert.Contains(input.Partitions, p => p.PartitionId == 5);
        Assert.Contains(input.Partitions, p => p.PartitionId == 8);
        Assert.Equal(2, input.Manifest.Count);
    }

    [Fact]
    public void MixedDurability_FallsBack()
    {
        bool ok = Build(
            [("acct/1", KeyValueDurability.Persistent), ("cache/x", KeyValueDurability.Ephemeral)],
            new() { ["acct/1"] = Set(1, [1]), ["cache/x"] = Set(1, [2]) },
            "acct/1", out DurableFinalizeInput? input);

        Assert.False(ok);
        Assert.Null(input);
    }

    [Fact]
    public void MissingStagedValue_FallsBack()
    {
        bool ok = Build(
            [("acct/1", KeyValueDurability.Persistent), ("acct/2", KeyValueDurability.Persistent)],
            new() { ["acct/1"] = Set(1, [1]) }, // acct/2 has no staged value
            "acct/1", out DurableFinalizeInput? input);

        Assert.False(ok);
        Assert.Null(input);
    }

    [Fact]
    public void NoAnchor_FallsBack()
    {
        bool ok = Build(
            [("acct/1", KeyValueDurability.Persistent)],
            new() { ["acct/1"] = Set(1, [1]) },
            anchor: "", out DurableFinalizeInput? input);

        Assert.False(ok);
        Assert.Null(input);
    }

    [Fact]
    public void EmptyModifiedKeys_FallsBack()
    {
        bool ok = Build([], new(), "acct/1", out DurableFinalizeInput? input);
        Assert.False(ok);
        Assert.Null(input);
    }

    [Fact]
    public void Deletion_NullValue_IsDeletedState()
    {
        bool ok = Build(
            [("acct/1", KeyValueDurability.Persistent)],
            new() { ["acct/1"] = Delete(4) },
            "acct/1", out DurableFinalizeInput? input);

        Assert.True(ok);
        Assert.Equal(KeyValueState.Deleted, input!.Partitions[0].Intents[0].State);
        Assert.Null(input.Partitions[0].Intents[0].Value);
    }

    [Fact]
    public void ValuelessSet_StaysSetState_NotDelete()
    {
        // A set staged with a null value is a key that exists and holds nothing. The staged state — not value
        // presence — decides the intent, so the transaction commits the key as Set, exactly as a direct
        // null-value set and the ticket path do.
        bool ok = Build(
            [("acct/1", KeyValueDurability.Persistent)],
            new() { ["acct/1"] = new StagedValue(null, KeyValueState.Set, 3, ExpiresMs: 0, NoRevision: false) },
            "acct/1", out DurableFinalizeInput? input);

        Assert.True(ok);
        Assert.Equal(KeyValueState.Set, input!.Partitions[0].Intents[0].State);
        Assert.Null(input.Partitions[0].Intents[0].Value);
    }

    [Fact]
    public void UndefinedStagedState_FallsBack()
    {
        // Every staging site records Set or Deleted; an Undefined state means the entry is not lossless, so
        // the freeze refuses it and the transaction takes the ticket path.
        bool ok = Build(
            [("acct/1", KeyValueDurability.Persistent)],
            new() { ["acct/1"] = new StagedValue([9], KeyValueState.Undefined, 3, ExpiresMs: 0, NoRevision: false) },
            "acct/1", out DurableFinalizeInput? input);

        Assert.False(ok);
        Assert.Null(input);
    }

    [Fact]
    public void TtlSet_ResolvesRelativeExpiryToCommitTimestampPlusMs()
    {
        // A staged relative TTL of 5000ms freezes to an absolute expiry anchored to the commit timestamp, not a
        // wall clock — so a TTL write is now durable-atomic instead of falling back to the ticket path.
        bool ok = Build(
            [("acct/1", KeyValueDurability.Persistent)],
            new() { ["acct/1"] = new StagedValue([9], KeyValueState.Set, 3, ExpiresMs: 5000, NoRevision: false) },
            "acct/1", out DurableFinalizeInput? input);

        Assert.True(ok);
        Assert.Equal(new HLCTimestamp(CommitTs.N, CommitTs.L + 5000, CommitTs.C), input!.Partitions[0].Intents[0].Expires);
    }

    [Fact]
    public void NoRevisionSet_PreservesFlagOnIntent()
    {
        // A staged SET NOREV freezes with NoRevision set, so the materialized durable write suppresses history
        // exactly as a direct write would — the flag is no longer dropped at staging.
        Build(
            [("acct/1", KeyValueDurability.Persistent)],
            new() { ["acct/1"] = SetNoRev(3, [9]) },
            "acct/1", out DurableFinalizeInput? input);

        Assert.True(input!.Partitions[0].Intents[0].NoRevision);
    }

    [Fact]
    public void OrdinarySet_DoesNotSuppressRevision()
    {
        Build(
            [("acct/1", KeyValueDurability.Persistent)],
            new() { ["acct/1"] = Set(3, [9]) },
            "acct/1", out DurableFinalizeInput? input);

        Assert.False(input!.Partitions[0].Intents[0].NoRevision);
    }

    [Fact]
    public void Intent_CarriesBucketDerivedFromKey()
    {
        // The prepared intent's bucket is the key's parent prefix, matching what the actor apply path recomputes,
        // rather than the null placeholder the freeze previously fabricated. A top-level key (no '/') has none.
        Build(
            [("acct/1", KeyValueDurability.Persistent), ("root", KeyValueDurability.Persistent)],
            new() { ["acct/1"] = Set(1, [1]), ["root"] = Set(1, [2]) },
            "acct/1", out DurableFinalizeInput? input);

        PreparedIntent acct = input!.Partitions.SelectMany(p => p.Intents).Single(i => i.Key == "acct/1");
        PreparedIntent root = input.Partitions.SelectMany(p => p.Intents).Single(i => i.Key == "root");
        Assert.Equal("acct", acct.Bucket);
        Assert.Null(root.Bucket);
    }

    [Fact]
    public void NonTtlSet_HasNoExpiry()
    {
        Build(
            [("acct/1", KeyValueDurability.Persistent)],
            new() { ["acct/1"] = Set(3, [9]) },
            "acct/1", out DurableFinalizeInput? input);

        Assert.Equal(HLCTimestamp.Zero, input!.Partitions[0].Intents[0].Expires);
    }

    [Fact]
    public void AllIntents_ShareOneCommitTimestampAndManifestHash()
    {
        Build(
            [("acct/1", KeyValueDurability.Persistent), ("idx/name/bob", KeyValueDurability.Persistent)],
            new() { ["acct/1"] = Set(1, [1]), ["idx/name/bob"] = Set(1, [2]) },
            "acct/1", out DurableFinalizeInput? input);

        long expectedHash = TransactionManifest.ComputeHash(TxId, Epoch, "acct/1", CommitTs, input!.Manifest);
        foreach (DurablePartitionPrepare partition in input.Partitions)
            foreach (PreparedIntent intent in partition.Intents)
            {
                Assert.Equal(CommitTs, intent.CommitTimestamp);
                Assert.Equal(expectedHash, intent.ManifestHash);
            }

        Assert.Equal(expectedHash, input.ManifestHash);
    }

    // ── Dispatch fences ─────────────────────────────────────────────────────────────────────────────────────

    private static Func<string, DurableKeyRoute> Routes(Dictionary<string, DurableKeyRoute> byKey) =>
        key => byKey.TryGetValue(key, out DurableKeyRoute route) ? route : throw new InvalidOperationException($"no route for {key}");

    private static (string, KeyValueDurability)[] Persistent(params string[] keys) =>
        keys.Select(k => (k, KeyValueDurability.Persistent)).ToArray();

    private static Dictionary<string, StagedValue> StagedSets(params string[] keys) =>
        keys.ToDictionary(k => k, _ => Set(1, [1]), StringComparer.Ordinal);

    [Fact]
    public void MixedSpacesOnOnePartition_FenceEachSpaceWithItsOwnKeyAndGeneration()
    {
        // A key-range row space (generation 1) and a hash-routed meta space (generation 0) share partition 3,
        // with the key-range key first. The group must carry one fence per space, each pairing the key with the
        // generation that key resolved to: pairing the first key with the last key's generation read as a moved
        // range at every dispatch and refused the commit on every round.
        Dictionary<string, DurableKeyRoute> routes = new(StringComparer.Ordinal)
        {
            ["rows/1"] = new(3, 1L, RangeStartKey: null, IsKeyRange: true),
            ["db/meta/t"] = new(3, 0L, RangeStartKey: null, IsKeyRange: false)
        };

        Assert.True(Build(Persistent("rows/1", "db/meta/t"), StagedSets("rows/1", "db/meta/t"), "rows/1", Routes(routes), out DurableFinalizeInput? input));

        DurablePartitionPrepare group = Assert.Single(input!.Partitions);
        Assert.Equal(3, group.PartitionId);
        Assert.Equal(2, group.Fences.Count);

        foreach (RangeFence fence in group.Fences)
            Assert.Equal(routes[fence.Key].Generation, fence.Generation);

        Assert.Contains(new RangeFence("rows/1", 1L), group.Fences);
        Assert.Contains(new RangeFence("db/meta/t", 0L), group.Fences);
    }

    [Fact]
    public void KeyOrderDoesNotChangeTheFences()
    {
        // The modified-key order comes from a hash set in production; whichever key the freeze meets first, the
        // fences are the same pairs.
        Dictionary<string, DurableKeyRoute> routes = new(StringComparer.Ordinal)
        {
            ["rows/1"] = new(3, 1L, RangeStartKey: null, IsKeyRange: true),
            ["db/meta/t"] = new(3, 0L, RangeStartKey: null, IsKeyRange: false)
        };

        Assert.True(Build(Persistent("rows/1", "db/meta/t"), StagedSets("rows/1", "db/meta/t"), "rows/1", Routes(routes), out DurableFinalizeInput? rowsFirst));
        Assert.True(Build(Persistent("db/meta/t", "rows/1"), StagedSets("rows/1", "db/meta/t"), "rows/1", Routes(routes), out DurableFinalizeInput? metaFirst));

        Assert.Equal(
            rowsFirst!.Partitions[0].Fences.OrderBy(f => f.Key, StringComparer.Ordinal),
            metaFirst!.Partitions[0].Fences.OrderBy(f => f.Key, StringComparer.Ordinal));
    }

    [Fact]
    public void TwoKeyRangeSpacesAtDifferentGenerations_FenceBoth()
    {
        // Two key-range spaces on one partition, at generations 1 and 2 (only one of them split so far).
        Dictionary<string, DurableKeyRoute> routes = new(StringComparer.Ordinal)
        {
            ["t:r/1"] = new(2, 1L, RangeStartKey: null, IsKeyRange: true),
            ["t:i:5/abc"] = new(2, 2L, RangeStartKey: null, IsKeyRange: true)
        };

        Assert.True(Build(Persistent("t:r/1", "t:i:5/abc"), StagedSets("t:r/1", "t:i:5/abc"), "t:r/1", Routes(routes), out DurableFinalizeInput? input));

        DurablePartitionPrepare group = Assert.Single(input!.Partitions);
        Assert.Contains(new RangeFence("t:r/1", 1L), group.Fences);
        Assert.Contains(new RangeFence("t:i:5/abc", 2L), group.Fences);
        Assert.Equal(2, group.Fences.Count);
    }

    [Fact]
    public void TwoDescriptorsOfOneSpace_FenceEveryKeyAtItsOwnGeneration()
    {
        // The space split: keys below "m" and keys from "m" live on two descriptors of the same partition at
        // different generations. Every key is fenced at the generation of its own descriptor, so a later move
        // of either half is seen, and a quiesce of one half is judged key by key.
        Dictionary<string, DurableKeyRoute> routes = new(StringComparer.Ordinal)
        {
            ["rows/a"] = new(4, 2L, RangeStartKey: null, IsKeyRange: true),
            ["rows/b"] = new(4, 2L, RangeStartKey: null, IsKeyRange: true),
            ["rows/m"] = new(4, 5L, RangeStartKey: "rows/m", IsKeyRange: true),
            ["rows/z"] = new(4, 5L, RangeStartKey: "rows/m", IsKeyRange: true)
        };

        Assert.True(Build(Persistent("rows/a", "rows/b", "rows/m", "rows/z"), StagedSets("rows/a", "rows/b", "rows/m", "rows/z"), "rows/a", Routes(routes), out DurableFinalizeInput? input));

        DurablePartitionPrepare group = Assert.Single(input!.Partitions);
        Assert.Equal(4, group.Fences.Count);
        Assert.Contains(new RangeFence("rows/a", 2L), group.Fences);
        Assert.Contains(new RangeFence("rows/b", 2L), group.Fences);
        Assert.Contains(new RangeFence("rows/m", 5L), group.Fences);
        Assert.Contains(new RangeFence("rows/z", 5L), group.Fences);
    }

    [Fact]
    public void KeyRangeKeysOfOneDescriptor_CarryOneFenceEach()
    {
        // A split quiesces only the half of a descriptor it moves, so whether the group may be appended to its
        // partition is decided key by key at dispatch: one fence per key-range key, not one per descriptor.
        Assert.True(Build(Persistent("acct/1", "acct/2", "acct/3"), StagedSets("acct/1", "acct/2", "acct/3"), "acct/1", Locate, out DurableFinalizeInput? input));

        DurablePartitionPrepare group = Assert.Single(input!.Partitions);
        Assert.Equal(3, group.Fences.Count);
        Assert.Contains(new RangeFence("acct/1", 7L), group.Fences);
        Assert.Contains(new RangeFence("acct/2", 7L), group.Fences);
        Assert.Contains(new RangeFence("acct/3", 7L), group.Fences);
    }

    [Fact]
    public void HashKeysOfOneSpace_ShareOneFence()
    {
        // A hash space has no descriptor to move or quiesce: one key stands for the whole space, at generation zero.
        Dictionary<string, DurableKeyRoute> routes = new(StringComparer.Ordinal)
        {
            ["db/meta/t1"] = new(3, 0L, RangeStartKey: null, IsKeyRange: false),
            ["db/meta/t2"] = new(3, 0L, RangeStartKey: null, IsKeyRange: false),
            ["db/meta/t3"] = new(3, 0L, RangeStartKey: null, IsKeyRange: false)
        };

        Assert.True(Build(Persistent("db/meta/t1", "db/meta/t2", "db/meta/t3"), StagedSets("db/meta/t1", "db/meta/t2", "db/meta/t3"), "db/meta/t1", Routes(routes), out DurableFinalizeInput? input));

        DurablePartitionPrepare group = Assert.Single(input!.Partitions);
        RangeFence fence = Assert.Single(group.Fences);
        Assert.Equal(0L, fence.Generation);
        Assert.StartsWith("db/meta/", fence.Key, StringComparison.Ordinal);
    }

    [Fact]
    public void AnchorFence_RidesOnTheAnchorPartitionGroup()
    {
        // The anchor key is not among the written keys but routes to the partition that holds them: the group's
        // bundle carries the record initialization, so it is fenced against the anchor descriptor as well.
        Dictionary<string, DurableKeyRoute> routes = new(StringComparer.Ordinal)
        {
            ["rows/1"] = new(5, 1L, RangeStartKey: null, IsKeyRange: true),
            ["coord/tx-1"] = new(5, 4L, RangeStartKey: null, IsKeyRange: true)
        };

        Assert.True(Build(Persistent("rows/1"), StagedSets("rows/1"), "coord/tx-1", Routes(routes), out DurableFinalizeInput? input));

        Assert.Equal(5, input!.AnchorPartitionId);
        Assert.Equal(4L, input.AnchorGeneration);
        Assert.Equal(new RangeFence("coord/tx-1", 4L), Assert.Single(input.AnchorFence));

        DurablePartitionPrepare group = Assert.Single(input.Partitions);
        Assert.Equal(2, group.Fences.Count);
        Assert.Contains(new RangeFence("rows/1", 1L), group.Fences);
        Assert.Contains(new RangeFence("coord/tx-1", 4L), group.Fences);
    }

    [Fact]
    public void AnchorOutsideTheParticipants_IsFencedByTheRecordPathAlone()
    {
        Dictionary<string, DurableKeyRoute> routes = new(StringComparer.Ordinal)
        {
            ["rows/1"] = new(5, 1L, RangeStartKey: null, IsKeyRange: true),
            ["coord/tx-1"] = new(9, 4L, RangeStartKey: null, IsKeyRange: true)
        };

        Assert.True(Build(Persistent("rows/1"), StagedSets("rows/1"), "coord/tx-1", Routes(routes), out DurableFinalizeInput? input));

        Assert.Equal(9, input!.AnchorPartitionId);
        DurablePartitionPrepare group = Assert.Single(input.Partitions);
        Assert.Equal(5, group.PartitionId);
        Assert.Equal(new RangeFence("rows/1", 1L), Assert.Single(group.Fences));
        Assert.Equal(new RangeFence("coord/tx-1", 4L), Assert.Single(input.AnchorFence));
    }

    // ── prepare groups ───────────────────────────────────────────────────────

    // Three of these values fit under the 1 MiB bound of a group, and a fourth does not.
    private const int LargeValueBytes = 300_000;

    private static string[] Keys(string prefix, int count) =>
        Enumerable.Range(0, count).Select(i => prefix + i.ToString("D2")).ToArray();

    private static Dictionary<string, StagedValue> LargeSets(params string[] keys) =>
        keys.ToDictionary(k => k, _ => Set(1, new byte[LargeValueBytes]), StringComparer.Ordinal);

    /// <summary>The prepare delta the finalizer encodes for <paramref name="group"/>.</summary>
    private static byte[] PrepareDelta(DurablePartitionPrepare group) =>
        PreparedIntentStore.SerializeDelta(group.Intents.Select(static intent => (PreparedIntentCommand)new PrepareIntentCommand(intent, 0)));

    [Fact]
    public void LargeWriteSetOnOnePartition_IsSplitIntoGroupsUnderTheBound()
    {
        string[] keys = Keys("rows/", 10);

        Assert.True(Build(Persistent(keys), LargeSets(keys), keys[0], out DurableFinalizeInput? input));

        // Before the split, the ten intents were one prepare delta of about 3 MB: one Raft entry, and one request
        // to a remote leader.
        Assert.Equal([3, 3, 3, 1], input!.Partitions.Select(static group => group.Intents.Count));
        Assert.All(input.Partitions, static group => Assert.Equal(5, group.PartitionId));

        // The groups keep the order of the modified keys, and together they hold every intent once.
        Assert.Equal(keys, input.Partitions.SelectMany(static group => group.Intents).Select(static intent => intent.Key));
        Assert.Equal(keys.Length, input.Manifest.Count);

        foreach (DurablePartitionPrepare group in input.Partitions)
        {
            long estimated = group.Intents.Sum(static intent => DurableFinalizeInputBuilder.EstimatePrepareBytes(intent, fencedByKey: true));
            Assert.InRange(estimated, 1, DurableFinalizeInputBuilder.MaxPrepareGroupBytes);

            // The estimate is not below the encoded delta, so the encoded group is under the bound too.
            Assert.InRange(PrepareDelta(group).Length, 1, estimated);

            // Each group is fenced by its own keys, at the generation each resolved to.
            Assert.Equal(group.Intents.Select(static intent => new RangeFence(intent.Key, 7L)), group.Fences);
        }
    }

    [Fact]
    public void WriteSetUnderTheBound_StaysOneGroup()
    {
        string[] keys = Keys("rows/", 3);

        Assert.True(Build(Persistent(keys), LargeSets(keys), keys[0], out DurableFinalizeInput? input));

        DurablePartitionPrepare group = Assert.Single(input!.Partitions);
        Assert.Equal(keys, group.Intents.Select(static intent => intent.Key));
    }

    [Fact]
    public void IntentAboveTheBound_IsAGroupOfItsOwn()
    {
        string[] keys = ["rows/a", "rows/b", "rows/c"];
        Dictionary<string, StagedValue> staged = new(StringComparer.Ordinal)
        {
            ["rows/a"] = Set(1, [1]),
            ["rows/b"] = Set(1, new byte[2 * 1024 * 1024]),
            ["rows/c"] = Set(1, [3])
        };

        Assert.True(Build(Persistent(keys), staged, "rows/a", out DurableFinalizeInput? input));

        Assert.Equal(
            [["rows/a"], ["rows/b"], ["rows/c"]],
            input!.Partitions.Select(static group => group.Intents.Select(static intent => intent.Key).ToArray()));
    }

    [Fact]
    public void AnchorFence_RidesOnTheFirstGroupOfTheAnchorPartitionOnly()
    {
        // The record initialization travels with the first group of the anchor partition, in one bundle, so that
        // group alone is fenced against the anchor descriptor.
        string[] keys = Keys("rows/", 10);
        Dictionary<string, DurableKeyRoute> routes = keys.ToDictionary(static key => key, static _ => new DurableKeyRoute(5, 1L, RangeStartKey: null, IsKeyRange: true), StringComparer.Ordinal);
        routes["coord/tx-1"] = new DurableKeyRoute(5, 4L, RangeStartKey: null, IsKeyRange: true);

        Assert.True(Build(Persistent(keys), LargeSets(keys), "coord/tx-1", Routes(routes), out DurableFinalizeInput? input));

        Assert.Equal(4, input!.Partitions.Count);
        Assert.Contains(new RangeFence("coord/tx-1", 4L), input.Partitions[0].Fences);

        for (int i = 1; i < input.Partitions.Count; i++)
            Assert.DoesNotContain(new RangeFence("coord/tx-1", 4L), input.Partitions[i].Fences);
    }

    [Fact]
    public void AnchorKeyWrittenInALaterGroup_FencesTheFirstGroupAsWell()
    {
        string[] keys = Keys("rows/", 10);

        Assert.True(Build(Persistent(keys), LargeSets(keys), "rows/09", out DurableFinalizeInput? input));

        Assert.Equal("rows/09", Assert.Single(input!.Partitions[^1].Intents).Key);
        Assert.Equal(new RangeFence("rows/09", 7L), Assert.Single(input.Partitions[^1].Fences));

        Assert.Contains(new RangeFence("rows/09", 7L), input.Partitions[0].Fences);
        Assert.Equal(4, input.Partitions[0].Fences.Count);
    }

    [Fact]
    public void HashSpaceSplitIntoGroups_IsFencedOnceInEachGroup()
    {
        string[] keys = Keys("db/meta/t", 10);
        Dictionary<string, DurableKeyRoute> routes = keys.ToDictionary(static key => key, static _ => new DurableKeyRoute(3, 0L, RangeStartKey: null, IsKeyRange: false), StringComparer.Ordinal);

        Assert.True(Build(Persistent(keys), LargeSets(keys), keys[0], Routes(routes), out DurableFinalizeInput? input));

        Assert.Equal(4, input!.Partitions.Count);

        foreach (DurablePartitionPrepare group in input.Partitions)
        {
            RangeFence fence = Assert.Single(group.Fences);
            Assert.Equal(0L, fence.Generation);
            Assert.Contains(group.Intents, intent => intent.Key == fence.Key);
        }
    }

    [Fact]
    public void GroupsOfTwoPartitions_KeepThePartitionOrderAndTheKeyOrder()
    {
        // The keys alternate between partition 5 (rows/) and partition 8 (idx/). Each partition fills its own groups.
        string[] keys = Enumerable.Range(0, 8).Select(static i => (i % 2 == 0 ? "rows/" : "idx/") + i.ToString("D2")).ToArray();

        Assert.True(Build(Persistent(keys), LargeSets(keys), keys[0], out DurableFinalizeInput? input));

        Assert.Equal([5, 5, 8, 8], input!.Partitions.Select(static group => group.PartitionId));
        Assert.Equal(["rows/00", "rows/02", "rows/04"], input.Partitions[0].Intents.Select(static intent => intent.Key));
        Assert.Equal(["rows/06"], input.Partitions[1].Intents.Select(static intent => intent.Key));
        Assert.Equal(["idx/01", "idx/03", "idx/05"], input.Partitions[2].Intents.Select(static intent => intent.Key));
        Assert.Equal(["idx/07"], input.Partitions[3].Intents.Select(static intent => intent.Key));
    }
}
