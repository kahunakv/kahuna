using Kahuna.Server.Configuration;
using Kahuna.Server.KeyValues;
using Kahuna.Server.KeyValues.Handlers;
using Kahuna.Server.KeyValues.Ranges;
using Kahuna.Server.Persistence.Backend;
using Kahuna.Server.Time;
using Kahuna.Shared.KeyValue;
using Kommander;
using Kommander.Communication.Memory;
using Kommander.Discovery;
using Kommander.Time;
using Kommander.WAL;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Logging.Abstractions;

namespace Kahuna.Server.Tests;

/// <summary>
/// One actor keeps the range locks of a key space in one table, and a key space with more than one range has one
/// partition for each range. A node that stops leading one of those partitions drops the range locks that this
/// partition granted, and keeps the locks that the other partitions of the key space granted.
/// </summary>
public sealed class TestDropLeaderStateRangeLocks : RaftTrackingTest
{
    private const string Space = "t:r";

    private const string SplitKey = Space + "/m";

    private const int LowerPartition = 5;

    private const int UpperPartition = 6;

    private static readonly HLCTimestamp Holder = new(1, 1_000, 0);

    [Fact]
    public void LossOfThePartitionOfTheFirstRange_KeepsTheLocksOfTheOtherRange()
    {
        KeyValueContext context = CreateContext(TwoRanges());

        KeyValueRangeLock lower = Hold(context, Space, Space + "/a", Space + "/a");
        KeyValueRangeLock upper = Hold(context, Space, Space + "/z", Space + "/z");
        KeyValueRangeLock upperRange = Hold(context, Space, Space + "/p", Space + "/t", RangeLockMode.Exclusive);

        Drop(context, LowerPartition);

        List<KeyValueRangeLock> left = context.LocksByRange[Space];
        Assert.DoesNotContain(lower, left);
        Assert.Contains(upper, left);
        Assert.Contains(upperRange, left);
        Assert.Equal(2, left.Count);
    }

    [Fact]
    public void LossOfThePartitionOfALaterRange_DropsItsLocksOnly()
    {
        KeyValueContext context = CreateContext(TwoRanges());

        KeyValueRangeLock lower = Hold(context, Space, Space + "/a", Space + "/a");
        KeyValueRangeLock upper = Hold(context, Space, Space + "/z", Space + "/z");
        KeyValueRangeLock upperTail = Hold(context, Space, Space + "/p", null);

        Drop(context, UpperPartition);

        List<KeyValueRangeLock> left = context.LocksByRange[Space];
        Assert.Contains(lower, left);
        Assert.DoesNotContain(upper, left);
        Assert.DoesNotContain(upperTail, left);
        Assert.Single(left);
    }

    [Fact]
    public void LossOfEachPartition_EmptiesTheTableOfTheKeySpace()
    {
        KeyValueContext context = CreateContext(TwoRanges());

        Hold(context, Space, Space + "/a", Space + "/a");
        Hold(context, Space, Space + "/z", Space + "/z");

        Drop(context, LowerPartition);
        Assert.True(context.LocksByRange.ContainsKey(Space));

        Drop(context, UpperPartition);
        Assert.False(context.LocksByRange.ContainsKey(Space));
    }

    /// <summary>
    /// A lock over keys of two partitions exists only after the map changed below it. The commit-time proof of its
    /// holder reads the term of one of the two partitions, and the table does not record which. The lock stays
    /// until its holder releases it or its lease ends.
    /// </summary>
    [Fact]
    public void LockOverTwoPartitions_StaysWhenOneOfThemIsLost()
    {
        KeyValueContext context = CreateContext(TwoRanges());

        KeyValueRangeLock across = Hold(context, Space, Space + "/k", Space + "/p");
        KeyValueRangeLock whole = Hold(context, Space, null, null);

        Drop(context, LowerPartition);
        Drop(context, UpperPartition);

        List<KeyValueRangeLock> left = context.LocksByRange[Space];
        Assert.Contains(across, left);
        Assert.Contains(whole, left);
    }

    [Fact]
    public void LockOverTwoRangesOfOnePartition_LeavesWithThatPartition()
    {
        KeyValueContext context = CreateContext(new RangeMap(
        [
            new RangeDescriptor { KeySpace = Space, StartKey = null, EndKey = Space + "/g", PartitionId = LowerPartition, Generation = 1 },
            new RangeDescriptor { KeySpace = Space, StartKey = Space + "/g", EndKey = SplitKey, PartitionId = LowerPartition, Generation = 1 },
            new RangeDescriptor { KeySpace = Space, StartKey = SplitKey, EndKey = null, PartitionId = UpperPartition, Generation = 1 }
        ]));

        KeyValueRangeLock across = Hold(context, Space, Space + "/a", Space + "/k");
        KeyValueRangeLock upper = Hold(context, Space, Space + "/z", Space + "/z");

        Drop(context, UpperPartition);
        Assert.Equal([across], context.LocksByRange[Space]);
        Assert.DoesNotContain(upper, context.LocksByRange[Space]);

        Drop(context, LowerPartition);
        Assert.False(context.LocksByRange.ContainsKey(Space));
    }

    /// <summary>
    /// The partition of the range that starts at a key grants the lock on that key, and the lock leaves with it.
    /// </summary>
    [Fact]
    public void LockOnTheFirstKeyOfARange_LeavesWithThePartitionOfThatRange()
    {
        KeyValueContext context = CreateContext(TwoRanges());

        KeyValueRangeLock onSplitKey = Hold(context, Space, SplitKey, SplitKey);

        Drop(context, LowerPartition);
        Assert.Contains(onSplitKey, context.LocksByRange[Space]);

        Drop(context, UpperPartition);
        Assert.False(context.LocksByRange.ContainsKey(Space));
    }

    /// <summary>
    /// A lock that ends at the first key of a range covers that key only when its end is inclusive. Each acquire over
    /// both ranges leaves a part with an exclusive end on the lower partition, and that part leaves with it.
    /// </summary>
    [Fact]
    public void LockThatEndsAtTheFirstKeyOfARange_IsJudgedByItsInclusiveFlag()
    {
        KeyValueContext context = CreateContext(TwoRanges());

        KeyValueRangeLock below = Hold(context, Space, Space + "/a", SplitKey, endInclusive: false);
        KeyValueRangeLock across = Hold(context, Space, Space + "/b", SplitKey);

        Drop(context, LowerPartition);

        List<KeyValueRangeLock> left = context.LocksByRange[Space];
        Assert.DoesNotContain(below, left);
        Assert.Contains(across, left);
    }

    [Fact]
    public void KeySpaceWithoutRanges_LocksLeaveWithItsHashPartition()
    {
        const string hashSpace = "h";

        KeyValueContext context = CreateContext(TwoRanges());
        int owner = PartitionDataEnumerator.OwnerOfKey(context.RangeMapStore.Current, hashSpace + "/", 1);

        KeyValueRangeLock point = Hold(context, hashSpace, hashSpace + "/a", hashSpace + "/a");
        KeyValueRangeLock whole = Hold(context, hashSpace, null, null);

        Drop(context, owner + 1);
        Assert.Equal([point, whole], context.LocksByRange[hashSpace]);

        Drop(context, owner);
        Assert.False(context.LocksByRange.ContainsKey(hashSpace));
    }

    private static RangeMap TwoRanges() => new(
    [
        new RangeDescriptor { KeySpace = Space, StartKey = null, EndKey = SplitKey, PartitionId = LowerPartition, Generation = 1 },
        new RangeDescriptor { KeySpace = Space, StartKey = SplitKey, EndKey = null, PartitionId = UpperPartition, Generation = 1 }
    ]);

    private static KeyValueRangeLock Hold(
        KeyValueContext context, string keySpace, string? startKey, string? endKey, RangeLockMode mode = RangeLockMode.Shared,
        bool endInclusive = true)
    {
        KeyValueRangeLock held = new()
        {
            TransactionId = Holder,
            StartKey = startKey,
            StartInclusive = true,
            EndKey = endKey,
            EndInclusive = endInclusive,
            Mode = mode
        };

        if (!context.LocksByRange.TryGetValue(keySpace, out List<KeyValueRangeLock>? locks))
            context.LocksByRange[keySpace] = locks = [];

        locks.Add(held);
        return held;
    }

    private static void Drop(KeyValueContext context, int partitionId) =>
        new DropLeaderStateHandler(context).Execute(new KeyValueRequest(
            KeyValueRequestType.DropLeaderState, HLCTimestamp.Zero, HLCTimestamp.Zero, string.Empty,
            null, null, -1, KeyValueFlags.None, 0, HLCTimestamp.Zero, KeyValueDurability.Persistent, 0, partitionId, default));

    private KeyValueContext CreateContext(RangeMap map)
    {
        KahunaConfiguration config = ConfigurationValidator.Validate(new()
        {
            LocksWorkers = 1,
            KeyValueWorkers = 1,
            BackgroundWriterWorkers = 1,
            Storage = "memory",
            CacheEntryTtl = TimeSpan.FromMinutes(5),
            CacheEntriesToRemove = 1000,
            MaxEntriesPerActor = 50_000,
            MaxBytesPerActor = 256L * 1024 * 1024,
            CollectBatchMax = 1000,
            RevisionRetention = 16
        });

        ILogger<IKahuna> logger = NullLogger<IKahuna>.Instance;
        ILogger<IRaft> raftLogger = NullLogger<IRaft>.Instance;

        RaftManager raft = Track(new RaftManager(
            new RaftConfiguration
            {
                NodeName = "drop-leader-state",
                NodeId = 1,
                Host = "localhost",
                Port = 0,
                InitialPartitions = 1,
                EnableQuiescence = false,
                PartitionExecutorPoolSize = 1
            },
            new StaticDiscovery([]),
            new InMemoryWAL(raftLogger),
            new InMemoryCommunication(),
            new HybridLogicalClock(),
            raftLogger));

        RangeMapStore rangeMapStore = new(NodeClock.System, raft, null, null, logger);
        rangeMapStore.CommitState(map);

        return new KeyValueContext(
            null!,
            new KeyValueStore(KeyValueStore.DefaultOrder, config.MaxEntriesPerActor),
            new Dictionary<string, KeyValueWriteIntent>(),
            new Dictionary<string, List<KeyValueRangeLock>>(),
            new Dictionary<int, KeyValueProposal>(),
            null!,
            null!,
            new MemoryPersistenceBackend(),
            raft,
            raft.ReadScheduler,
            new KeySpaceRegistry(),
            rangeMapStore,
            config,
            logger);
    }
}
