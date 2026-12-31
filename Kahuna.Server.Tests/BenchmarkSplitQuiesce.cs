using System.Globalization;
using Kahuna.Server.Communication.Internode;
using Kahuna.Server.KeyValues;
using Kahuna.Server.KeyValues.Ranges;
using Kahuna.Server.Time;
using Kahuna.Shared.KeyValue;
using Kommander;
using Kommander.Communication.Memory;
using Kommander.Time;
using Kommander.WAL;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Logging.Abstractions;

namespace Kahuna.Server.Tests;

/// <summary>
/// How long a split refuses the writes of the moving half, by the size of that half: three nodes in this process, full
/// replication, a RocksDB store and a RocksDB write-ahead log with synchronous writes. Set KAHUNA_BENCH_SPLIT=1 to run.
/// KAHUNA_BENCH_DIR selects the disk (a temporary directory in memory makes a synchronous write free), and
/// KAHUNA_BENCH_OUT the file of the results.
/// </summary>
public sealed class BenchmarkSplitQuiesce : BaseCluster
{
    private const string Space = "t:bench";

    private const string SplitKey = Space + "/m";

    private const int SourcePartition = RangeMapStore.FirstDataPartitionId;

    private const int ValueBytes = 100;

    [Theory]
    [Trait("Category", "Performance")]
    [InlineData(500, 0, 0)]
    [InlineData(5_000, 0, 0)]
    [InlineData(50_000, 0, 0)]
    [InlineData(500, 50_000, 0)]
    [InlineData(50_000, 0, 500)]
    public async Task MeasureTheStepsInsideTheQuiesce(int rows, int tombstones, int changedAfterTheFirstCopy)
    {
        if (Environment.GetEnvironmentVariable("KAHUNA_BENCH_SPLIT") != "1")
            return;

        CancellationToken ct = TestContext.Current.CancellationToken;
        string directory = Path.Combine(
            Environment.GetEnvironmentVariable("KAHUNA_BENCH_DIR") ?? Path.GetTempPath(), "kahuna-split-bench-" + Guid.NewGuid().ToString("N"));

        (IRaft[] rafts, KahunaManager[] nodes) = await AssembleOnDisk(directory, ct);

        try
        {
            foreach (KahunaManager node in nodes)
                node.RegisterKeyRange(Space);

            KahunaManager driver = nodes[await LeaderOf(RangeMapStore.MetaPartitionId, rafts, ct)];

            Assert.True(await driver.RangeMapStore.MutateAsync(
                _ => [new RangeDescriptor { KeySpace = Space, StartKey = null, EndKey = null, PartitionId = SourcePartition, Generation = 1 }], ct));

            foreach (KahunaManager node in nodes)
                await WaitUntilAsync(() => node.RangeMapStore.Current.Find(Space, SplitKey)?.Generation == 1, timeoutMs: 30_000);

            await SetAll(driver, [Space + "/a"], ct);
            await SetAll(driver, [.. Keys("r", rows)], ct);
            await SetAll(driver, [.. Keys("t", tombstones)], ct);

            await Parallel.ForEachAsync(Keys("t", tombstones), new ParallelOptions { MaxDegreeOfParallelism = 256, CancellationToken = ct }, async (key, token) =>
                await RetryOnMustRetryAsync(
                    () => driver.LocateAndTryDeleteKeyValue(HLCTimestamp.Zero, key, KeyValueDurability.Persistent, token),
                    static r => r.Type, timeoutMs: 60_000));

            long started = 0, copied = 0, settled = 0;
            int pagesBefore = 0, pagesInside = 0;

            driver.KeyValues.BeforeRangePageReplicated = _ =>
            {
                if (Volatile.Read(ref copied) == 0)
                    Interlocked.Increment(ref pagesBefore);
                else
                    Interlocked.Increment(ref pagesInside);
            };

            driver.RangeSplitter.AfterBulkCopy = async () =>
            {
                if (changedAfterTheFirstCopy > 0)
                    await SetAll(driver, [.. Keys("r", rows).Where((_, i) => i % (rows / changedAfterTheFirstCopy) == 0)], ct);

                Volatile.Write(ref copied, Environment.TickCount64);
            };

            started = Environment.TickCount64;
            SplitOutcome outcome = await driver.ForceSplitAtKeyAsync(
                Space, SplitKey, () => { settled = Environment.TickCount64; return Task.CompletedTask; }, ct);

            Assert.Equal(SplitStatus.Succeeded, outcome.Status);

            string line = string.Create(CultureInfo.InvariantCulture,
                $"rows={rows} tombstones={tombstones} changed={changedAfterTheFirstCopy}: inside the quiesce {settled - copied} ms and {pagesInside} page(s), before it {copied - started} ms and {pagesBefore} page(s)");

            TestContext.Current.TestOutputHelper?.WriteLine(line);

            if (Environment.GetEnvironmentVariable("KAHUNA_BENCH_OUT") is { } output)
                await File.AppendAllLinesAsync(output, [line], ct);
        }
        finally
        {
            await LeaveCluster(rafts[0], rafts[1], rafts[2]);

            try { Directory.Delete(directory, recursive: true); } catch (IOException) { /* The stores can still close their files. */ }
        }
    }

    private static IEnumerable<string> Keys(string family, int count) =>
        Enumerable.Range(0, count).Select(i => string.Create(CultureInfo.InvariantCulture, $"{Space}/{family}{i:D9}"));

    private static async Task SetAll(KahunaManager kahuna, string[] keys, CancellationToken ct) =>
        await Parallel.ForEachAsync(keys, new ParallelOptions { MaxDegreeOfParallelism = 256, CancellationToken = ct }, async (key, token) =>
        {
            byte[] value = new byte[ValueBytes];
            Random.Shared.NextBytes(value);

            KeyValueWriteAnswer answer = await RetryOnMustRetryAsync(
                () => kahuna.LocateAndTrySetKeyValue(
                    HLCTimestamp.Zero, key, value, null, -1, KeyValueFlags.Set, 0, KeyValueDurability.Persistent, token),
                static r => r.Type, timeoutMs: 60_000);

            Assert.Equal(KeyValueResponseType.Set, answer.Type);
        });

    private static async Task<int> LeaderOf(int partition, IRaft[] rafts, CancellationToken ct)
    {
        while (true)
        {
            for (int i = 0; i < rafts.Length; i++)
            {
                if (await rafts[i].AmILeaderIfHosted(partition, ct))
                    return i;
            }

            await Task.Delay(50, ct);
        }
    }

    private static async Task<(IRaft[] Rafts, KahunaManager[] Nodes)> AssembleOnDisk(string directory, CancellationToken ct)
    {
        const int partitions = 4;

        Directory.CreateDirectory(directory);

        InMemoryCommunication raftTransport = new();
        MemoryInterNodeCommmunication nodeTransport = new();
        string[] endpoints = ["localhost:8001", "localhost:8002", "localhost:8003"];

        IRaft[] rafts = new IRaft[endpoints.Length];
        IKahuna[] nodes = new IKahuna[endpoints.Length];

        for (int i = 0; i < endpoints.Length; i++)
        {
            string self = endpoints[i];

            (rafts[i], nodes[i]) = BuildNode(
                nodeTransport, raftTransport, "rocksdb", i + 1, 8001 + i, endpoints.Where(endpoint => endpoint != self),
                NullLogger<IRaft>.Instance, NullLogger<IKahuna>.Instance, partitions,
                configureKahuna: configuration =>
                {
                    configuration.Storage = "rocksdb";
                    configuration.StoragePath = directory;
                },
                createWal: logger => new RocksDbWAL(directory, "wal-" + Guid.NewGuid().ToString("N"), logger, syncWrites: true));
        }

        nodeTransport.SetNodes(endpoints.Zip(nodes).ToDictionary(static pair => pair.First, static pair => pair.Second));
        raftTransport.SetNodes(endpoints.Zip(rafts).ToDictionary(static pair => pair.First, static pair => pair.Second));

        await Task.WhenAll(rafts.Select(raft => raft.JoinCluster(ct)));

        for (int partition = 0; partition <= partitions; partition++)
            await LeaderOf(partition, rafts, ct);

        return (rafts, [.. nodes.Cast<KahunaManager>()]);
    }
}
