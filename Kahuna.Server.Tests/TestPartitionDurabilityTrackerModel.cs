using Kahuna.Server.Persistence;

namespace Kahuna.Server.Tests;

/// <summary>
/// Checks the durability tracker against a model that keeps every pending index of a partition in one map, with
/// the set of channels each index waits for. The model states the rules directly and walks the map for each
/// answer. The tracker keeps one structure per channel, and must give the same answers after every operation: a
/// higher watermark would let the WAL drop an entry whose effects are not durable.
/// </summary>
public sealed class TestPartitionDurabilityTrackerModel
{
    private static readonly DurabilityChannel[] SnapshotChannels =
        [DurabilityChannel.Receipts, DurabilityChannel.TransactionRecords, DurabilityChannel.PreparedIntents];

    private static readonly DurabilityChannel[] AllChannels = [DurabilityChannel.Flush, .. SnapshotChannels];

    private sealed class Model
    {
        private sealed class State
        {
            public readonly SortedDictionary<long, HashSet<DurabilityChannel>> Pending = [];

            public readonly Dictionary<long, int> Rows = [];

            public readonly Dictionary<DurabilityChannel, long> Applied = [];

            public long HighestRegistered = -1;
        }

        private readonly Dictionary<int, State> partitions = [];

        public IEnumerable<int> Partitions => partitions.Keys;

        private State GetOrAdd(int partitionId)
        {
            if (!partitions.TryGetValue(partitionId, out State? state))
                partitions[partitionId] = state = new();

            return state;
        }

        public void RegisterPending(int partitionId, long index, params DurabilityChannel[] channels)
        {
            State state = GetOrAdd(partitionId);

            if (index <= state.HighestRegistered)
                return;

            state.Pending[index] = [.. channels];
            state.HighestRegistered = index;
        }

        public void RegisterDurable(int partitionId, long index)
        {
            State state = GetOrAdd(partitionId);
            state.HighestRegistered = Math.Max(state.HighestRegistered, index);
        }

        public bool AddPending(int partitionId, long index, DurabilityChannel channel)
        {
            if (!partitions.TryGetValue(partitionId, out State? state) || !state.Pending.TryGetValue(index, out HashSet<DurabilityChannel>? channels))
                return false;

            channels.Add(channel);
            return true;
        }

        public bool AddPendingFlushRow(int partitionId, long index)
        {
            if (!AddPending(partitionId, index, DurabilityChannel.Flush))
                return false;

            Dictionary<long, int> rows = partitions[partitionId].Rows;
            rows[index] = rows.GetValueOrDefault(index) + 1;
            return true;
        }

        public void MarkApplied(int partitionId, long index, DurabilityChannel channel)
        {
            State state = GetOrAdd(partitionId);
            state.Applied[channel] = Math.Max(state.Applied.GetValueOrDefault(channel, -1), index);
        }

        public void Resolve(int partitionId, long index)
        {
            if (!partitions.TryGetValue(partitionId, out State? state) || !state.Pending.ContainsKey(index))
                return;

            if (state.Rows.TryGetValue(index, out int rows) && rows > 1)
            {
                state.Rows[index] = rows - 1;
                return;
            }

            state.Rows.Remove(index);
            Clear(state, index, DurabilityChannel.Flush);
        }

        public void ResolveUpTo(int partitionId, DurabilityChannel channel, long ceiling)
        {
            if (!partitions.TryGetValue(partitionId, out State? state))
                return;

            foreach (long index in state.Pending.Keys.TakeWhile(index => index <= ceiling).ToList())
                Clear(state, index, channel);
        }

        public void SeedInstalledThrough(int partitionId, long upTo)
        {
            State state = GetOrAdd(partitionId);

            foreach (long index in state.Pending.Keys.TakeWhile(index => index <= upTo).ToList())
            {
                state.Pending.Remove(index);
                state.Rows.Remove(index);
            }

            state.HighestRegistered = Math.Max(state.HighestRegistered, upTo);

            foreach (DurabilityChannel channel in AllChannels)
                state.Applied[channel] = Math.Max(state.Applied.GetValueOrDefault(channel, -1), upTo);
        }

        public void Forget(int partitionId) => partitions.Remove(partitionId);

        public long GetHighestApplied(int partitionId, DurabilityChannel channel) =>
            partitions.TryGetValue(partitionId, out State? state) ? state.Applied.GetValueOrDefault(channel, -1) : -1;

        public bool HasPendingSnapshotWork(int partitionId) =>
            partitions.TryGetValue(partitionId, out State? state)
            && state.Pending.Values.Any(channels => channels.Any(channel => channel != DurabilityChannel.Flush));

        public long GetWatermark(int partitionId)
        {
            if (!partitions.TryGetValue(partitionId, out State? state))
                return -1;

            return state.Pending.Count > 0 ? state.Pending.Keys.First() - 1 : state.HighestRegistered;
        }

        private static void Clear(State state, long index, DurabilityChannel channel)
        {
            HashSet<DurabilityChannel> channels = state.Pending[index];
            channels.Remove(channel);

            if (channels.Count == 0)
                state.Pending.Remove(index);
        }
    }

    [Fact]
    public void RandomOperations_GiveTheAnswersOfTheModel()
    {
        const int partitions = 2;

        for (int seed = 0; seed < 200; seed++)
        {
            Random random = new(seed);
            PartitionDurabilityTracker tracker = new();
            Model model = new();
            long[] next = new long[partitions];

            // Some seeds resolve often and keep a short backlog, others let it grow.
            int resolveWeight = random.Next(1, 40);

            for (int step = 0; step < 1_500; step++)
            {
                int partition = random.Next(partitions);
                long recent = Math.Max(0, next[partition] - random.Next(40));
                DurabilityChannel snapshot = SnapshotChannels[random.Next(SnapshotChannels.Length)];
                DurabilityChannel any = AllChannels[random.Next(AllChannels.Length)];
                string operation;

                switch (random.Next(100 + resolveWeight))
                {
                    case < 30:
                        // Mostly the next index of the log, with gaps for entries that are never delivered, and
                        // sometimes the redelivery of an earlier one.
                        long index = random.Next(10) == 0 ? recent : next[partition] += random.Next(1, 4);

                        if (random.Next(2) == 0)
                        {
                            operation = $"RegisterPending({index}, {any})";
                            tracker.RegisterPending(partition, index, any);
                            model.RegisterPending(partition, index, any);
                        }
                        else
                        {
                            operation = $"RegisterPending({index}, {any}, {snapshot})";
                            tracker.RegisterPending(partition, index, any, snapshot);
                            model.RegisterPending(partition, index, any, snapshot);
                        }

                        break;

                    case < 35:
                        long durable = next[partition] += random.Next(0, 3);
                        operation = $"RegisterDurable({durable})";
                        tracker.RegisterDurable(partition, durable);
                        model.RegisterDurable(partition, durable);
                        break;

                    case < 45:
                        operation = $"AddPending({recent}, {any})";
                        Assert.Equal(model.AddPending(partition, recent, any), tracker.AddPending(partition, recent, any));
                        break;

                    case < 57:
                        operation = $"AddPendingFlushRow({recent})";
                        Assert.Equal(model.AddPendingFlushRow(partition, recent), tracker.AddPendingFlushRow(partition, recent));
                        break;

                    case < 67:
                        operation = $"MarkApplied({recent}, {any})";
                        tracker.MarkApplied(partition, recent, any);
                        model.MarkApplied(partition, recent, any);
                        break;

                    case < 98:
                        operation = $"Resolve({recent})";
                        tracker.Resolve(partition, recent);
                        model.Resolve(partition, recent);
                        break;

                    case 98:
                        operation = $"SeedInstalledThrough({recent})";
                        tracker.SeedInstalledThrough(partition, recent);
                        model.SeedInstalledThrough(partition, recent);
                        break;

                    case 99:
                        if (random.Next(5) != 0)
                            continue;

                        operation = "Forget";
                        tracker.Forget(partition);
                        model.Forget(partition);
                        break;

                    default:
                        operation = $"ResolveUpTo({snapshot}, {recent})";
                        tracker.ResolveUpTo(partition, snapshot, recent);
                        model.ResolveUpTo(partition, snapshot, recent);
                        break;
                }

                string at = $"seed {seed}, step {step}, partition {partition}: {operation}";

                for (int id = 0; id < partitions; id++)
                {
                    long expected = model.GetWatermark(id);
                    long actual = tracker.GetWatermark(id);
                    Assert.True(expected == actual, $"{at}: watermark {actual}, expected {expected}");

                    Assert.True(
                        model.HasPendingSnapshotWork(id) == tracker.HasPendingSnapshotWork(id),
                        $"{at}: pending snapshot work {tracker.HasPendingSnapshotWork(id)}");

                    foreach (DurabilityChannel channel in AllChannels)
                        Assert.Equal(model.GetHighestApplied(id, channel), tracker.GetHighestApplied(id, channel));
                }

                Assert.Equal(model.Partitions.Order(), tracker.ObservedPartitions.Order());
            }
        }
    }

    /// <summary>
    /// A redelivered entry that is still pending can be widened with a channel on which later entries are already
    /// pending. It goes below them, so a snapshot that covers it alone releases it alone.
    /// </summary>
    [Fact]
    public void AnEntryWidenedAfterLaterOnesRegistered_KeepsItsPlaceInTheChannel()
    {
        PartitionDurabilityTracker tracker = new();

        tracker.RegisterPending(1, 10, DurabilityChannel.PreparedIntents);
        tracker.RegisterPending(1, 11, DurabilityChannel.Receipts);
        tracker.RegisterPending(1, 12, DurabilityChannel.Receipts);

        Assert.True(tracker.AddPending(1, 10, DurabilityChannel.Receipts));

        tracker.ResolveUpTo(1, DurabilityChannel.PreparedIntents, 10);
        Assert.Equal(9, tracker.GetWatermark(1));

        tracker.ResolveUpTo(1, DurabilityChannel.Receipts, 10);
        Assert.Equal(10, tracker.GetWatermark(1));

        tracker.ResolveUpTo(1, DurabilityChannel.Receipts, 12);
        Assert.Equal(12, tracker.GetWatermark(1));
    }

    [Fact]
    public void ResolveUpTo_RefusesTheFlushChannel()
    {
        PartitionDurabilityTracker tracker = new();
        tracker.RegisterPending(1, 10, DurabilityChannel.Flush);

        Assert.Throws<ArgumentOutOfRangeException>(() => tracker.ResolveUpTo(1, DurabilityChannel.Flush, 10));
        Assert.Equal(9, tracker.GetWatermark(1));
    }

    /// <summary>
    /// The resolution of a large backlog allocates nothing. A list of the resolved indexes, or any other work per
    /// index, would hold the lock that the applies of the partition wait for.
    /// </summary>
    [Fact]
    public void ResolveUpTo_OverALargeBacklog_AllocatesNothing()
    {
        const long entries = 200_000;
        PartitionDurabilityTracker tracker = new();

        // One warm-up partition, so the measured calls run compiled code only.
        foreach (int partition in new[] { 1, 2 })
        {
            for (long index = 0; index < entries; index++)
            {
                if (index % 3 == 0)
                    tracker.RegisterPending(partition, index, DurabilityChannel.Flush, DurabilityChannel.Receipts);
                else
                    tracker.RegisterPending(partition, index, DurabilityChannel.TransactionRecords, DurabilityChannel.PreparedIntents);
            }

            long before = GC.GetAllocatedBytesForCurrentThread();

            foreach (DurabilityChannel channel in SnapshotChannels)
                tracker.ResolveUpTo(partition, channel, entries - 10);

            long watermark = tracker.GetWatermark(partition);
            bool pending = tracker.HasPendingSnapshotWork(partition);
            long allocated = GC.GetAllocatedBytesForCurrentThread() - before;

            Assert.Equal(-1, watermark);
            Assert.True(pending);

            if (partition == 2)
                Assert.Equal(0, allocated);
        }
    }

    /// <summary>
    /// One thread applies entries in log order while a flush thread and a snapshot thread resolve them, and a
    /// reader takes the watermark. The watermark must never pass an entry whose artifacts are not all durable,
    /// must never move back, and must reach the last entry at the end.
    /// </summary>
    [Fact]
    public async Task ConcurrentAppliesAndResolutions_NeverRaiseTheWatermarkOverAnUnresolvedEntry()
    {
        const int entries = 60_000;
        CancellationToken cancellationToken = TestContext.Current.CancellationToken;

        PartitionDurabilityTracker tracker = new();
        System.Collections.Concurrent.ConcurrentQueue<long> flushes = new();

        // What each entry still waits for, one bit per channel. A resolver clears the bit before it tells the
        // tracker, so an entry at or below a watermark must read zero here.
        int[] waiting = new int[entries];

        Task apply = Task.Run(() =>
        {
            Random random = new(7);

            for (int index = 0; index < entries; index++)
            {
                DurabilityChannel first = AllChannels[random.Next(AllChannels.Length)];
                DurabilityChannel second = SnapshotChannels[random.Next(SnapshotChannels.Length)];

                Volatile.Write(ref waiting[index], (1 << (int)first) | (1 << (int)second));
                tracker.RegisterPending(1, index, first, second);

                if (first == DurabilityChannel.Flush)
                    flushes.Enqueue(index);
                else
                    tracker.MarkApplied(1, index, first);

                tracker.MarkApplied(1, index, second);
            }
        }, cancellationToken);

        Task flush = Task.Run(() =>
        {
            while (!apply.IsCompleted || !flushes.IsEmpty)
            {
                if (!flushes.TryDequeue(out long index))
                {
                    Thread.Yield();
                    continue;
                }

                Interlocked.And(ref waiting[index], ~(1 << (int)DurabilityChannel.Flush));
                tracker.Resolve(1, index);
            }
        }, cancellationToken);

        Task snapshots = Task.Run(() =>
        {
            int[] resolvedThrough = [-1, -1, -1, -1];
            bool last;

            do
            {
                last = apply.IsCompleted;

                foreach (DurabilityChannel channel in SnapshotChannels)
                {
                    int ceiling = (int)tracker.GetHighestApplied(1, channel);

                    for (int index = resolvedThrough[(int)channel] + 1; index <= ceiling; index++)
                        Interlocked.And(ref waiting[index], ~(1 << (int)channel));

                    resolvedThrough[(int)channel] = Math.Max(resolvedThrough[(int)channel], ceiling);
                    tracker.ResolveUpTo(1, channel, ceiling);
                }

                Thread.Yield();
            } while (!last);
        }, cancellationToken);

        Task resolvers = Task.WhenAll(apply, flush, snapshots);
        long checkedThrough = -1;

        while (!resolvers.IsCompleted)
        {
            long watermark = tracker.GetWatermark(1);
            Assert.True(watermark >= checkedThrough, $"the watermark moved back from {checkedThrough} to {watermark}");

            for (long index = checkedThrough + 1; index <= watermark; index++)
                Assert.Equal(0, Volatile.Read(ref waiting[index]));

            checkedThrough = watermark;
            await Task.Yield();
        }

        await resolvers;

        Assert.Equal(entries - 1, tracker.GetWatermark(1));
        Assert.False(tracker.HasPendingSnapshotWork(1));
    }
}
