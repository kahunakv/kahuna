using BenchmarkDotNet.Attributes;
using BenchmarkDotNet.Engines;
using Kahuna.Server.Persistence;

namespace Kahuna.Microbenchmarks;

/// <summary>
/// Measures the three snapshot resolutions that end a checkpoint capture, over the entries that one checkpoint
/// interval leaves behind. Every apply of the partition waits for the lock while a resolution runs, so this time
/// is a stall of the Raft apply path.
///
/// <para><b>OneMap</b> keeps every pending index of the partition in one sorted map with a mask of the channels
/// it waits for. A resolution walks the map up to the ceiling and removes or rewrites each entry of its channel.
/// </para>
///
/// <para><b>Tracker</b> is <see cref="PartitionDurabilityTracker"/>, which keeps the indexes of each snapshot
/// channel in a queue of their own and drops them from its head.</para>
///
/// <para>The backlog is the log of a transactional load: a record entry, a prepare entry, and a settle entry that
/// also installs a row and derives a receipt. The rows are flushed already, except for the most recent ones.</para>
///
/// <para><b>Result</b> (net10.0, Apple silicon, 500,000 entries): OneMap 60 ms and 21 MB, Tracker 4 to 12 us and no
/// allocation.</para>
/// </summary>
[MemoryDiagnoser]
[SimpleJob(RunStrategy.Monitoring, warmupCount: 3, iterationCount: 12, invocationCount: 1)]
public class DurabilityTrackerResolveBenchmark
{
    private const int Partition = 1;

    /// <summary>Entries that arrived while the snapshots were written, above every ceiling.</summary>
    private const int Tail = 1_000;

    private static readonly DurabilityChannel[] Channels =
        [DurabilityChannel.Receipts, DurabilityChannel.TransactionRecords, DurabilityChannel.PreparedIntents];

    [Params(50_000, 500_000)]
    public int Entries;

    private PartitionDurabilityTracker tracker = null!;

    private OneMapTracker oneMap = null!;

    [IterationSetup]
    public void Setup()
    {
        tracker = new();
        oneMap = new();

        int flushedBelow = Entries - Entries / 20;

        for (int index = 0; index < Entries + Tail; index++)
        {
            switch (index % 3)
            {
                case 0:
                    Register(index, DurabilityChannel.TransactionRecords);
                    break;

                case 1:
                    Register(index, DurabilityChannel.PreparedIntents);
                    break;

                default:
                    Register(index, DurabilityChannel.PreparedIntents);
                    tracker.AddPending(Partition, index, DurabilityChannel.Receipts);
                    oneMap.Add(index, DurabilityChannel.Receipts);

                    if (index >= flushedBelow)
                    {
                        tracker.AddPendingFlushRow(Partition, index);
                        oneMap.Add(index, DurabilityChannel.Flush);
                    }

                    break;
            }
        }
    }

    private void Register(int index, DurabilityChannel channel)
    {
        tracker.RegisterPending(Partition, index, channel);
        oneMap.Add(index, channel);
    }

    [Benchmark(Baseline = true)]
    public long OneMap()
    {
        foreach (DurabilityChannel channel in Channels)
            oneMap.ResolveUpTo(channel, Entries);

        return oneMap.Watermark();
    }

    [Benchmark]
    public long Tracker()
    {
        foreach (DurabilityChannel channel in Channels)
            tracker.ResolveUpTo(Partition, channel, Entries);

        return tracker.GetWatermark(Partition);
    }

    private sealed class OneMapTracker
    {
        private readonly SortedDictionary<long, byte> pending = [];

        public void Add(long index, DurabilityChannel channel) =>
            pending[index] = (byte)(pending.GetValueOrDefault(index) | (1 << (int)channel));

        public void ResolveUpTo(DurabilityChannel channel, long ceiling)
        {
            byte mask = (byte)(1 << (int)channel);

            lock (pending)
            {
                List<long> resolved = [];
                List<(long Index, byte Remaining)> narrowed = [];

                foreach (KeyValuePair<long, byte> entry in pending)
                {
                    if (entry.Key > ceiling)
                        break;

                    if ((entry.Value & mask) == 0)
                        continue;

                    byte remaining = (byte)(entry.Value & ~mask);

                    if (remaining == 0)
                        resolved.Add(entry.Key);
                    else
                        narrowed.Add((entry.Key, remaining));
                }

                foreach (long index in resolved)
                    pending.Remove(index);

                foreach ((long index, byte remaining) in narrowed)
                    pending[index] = remaining;
            }
        }

        public long Watermark()
        {
            lock (pending)
            {
                foreach (KeyValuePair<long, byte> entry in pending)
                    return entry.Key - 1;

                return -1;
            }
        }
    }
}
