using System.Text;
using Kahuna.Server.KeyValues;
using Kahuna.Server.KeyValues.Ranges;
using Kahuna.Server.Time;
using Kahuna.Shared.KeyValue;
using Kommander;
using Kommander.Time;
using Microsoft.Extensions.Logging;

namespace Kahuna.Server.Tests;

/// <summary>
/// A split reads the moving range twice: once while the range accepts writes, and once inside the quiesce. The second
/// pass writes only what changed since the first one, so the quiesce does not grow with the entries of the range. That
/// is safe only while the copy hold of the split keeps the rows of the first pass on every node.
/// </summary>
public sealed class TestSplitSecondPass : BaseCluster
{
    private const string Space = "t:second";

    private const string SplitKey = Space + "/m";

    private const string StayedKey = Space + "/a";

    private const int SourcePartition = RangeMapStore.FirstDataPartitionId;

    // More than two pages of each kind.
    private const int RowsOfEachKind = 600;

    private readonly ILogger<IRaft> raftLogger;

    private readonly ILogger<IKahuna> kahunaLogger;

    public TestSplitSecondPass(ITestOutputHelper outputHelper)
    {
        ILoggerFactory loggerFactory = TestLogFactory.Create(outputHelper);
        raftLogger = loggerFactory.CreateLogger<IRaft>();
        kahunaLogger = loggerFactory.CreateLogger<IKahuna>();
    }

    private static string Live(int i) => $"{Space}/r{i:D5}";

    private static string Gone(int i) => $"{Space}/t{i:D5}";

    private sealed record Cluster(IRaft[] Rafts, KahunaManager[] Nodes, KahunaManager Driver);

    private async Task<Cluster> AssembleWithOneRange(CancellationToken ct)
    {
        (IRaft[] rafts, IKahuna[] kahunas) = await AssembleCluster(3, "memory", 4, raftLogger, kahunaLogger);
        KahunaManager[] nodes = [.. kahunas.Cast<KahunaManager>()];

        foreach (KahunaManager node in nodes)
            node.RegisterKeyRange(Space);

        int metaLeader = -1;
        await WaitUntilAsync(async () =>
        {
            for (int i = 0; i < rafts.Length; i++)
            {
                if (await rafts[i].AmILeaderIfHosted(RangeMapStore.MetaPartitionId, ct))
                    metaLeader = i;
            }

            return metaLeader >= 0;
        }, timeoutMs: 30_000);

        Assert.True(await nodes[metaLeader].RangeMapStore.MutateAsync(
            _ => [new RangeDescriptor { KeySpace = Space, StartKey = null, EndKey = null, PartitionId = SourcePartition, Generation = 1 }], ct));

        foreach (KahunaManager node in nodes)
            await WaitUntilAsync(() => node.RangeMapStore.Current.Find(Space, SplitKey)?.Generation == 1, timeoutMs: 30_000);

        return new Cluster(rafts, nodes, nodes[metaLeader]);
    }

    private static Task Set(KahunaManager kahuna, IEnumerable<string> keys, string value, CancellationToken ct) =>
        Parallel.ForEachAsync(keys, new ParallelOptions { MaxDegreeOfParallelism = 64, CancellationToken = ct }, async (key, token) =>
        {
            KeyValueWriteAnswer answer = await RetryOnMustRetryAsync(
                () => kahuna.LocateAndTrySetKeyValue(
                    HLCTimestamp.Zero, key, Encoding.UTF8.GetBytes(value), null, -1, KeyValueFlags.Set, 0, KeyValueDurability.Persistent, token),
                static r => r.Type, timeoutMs: 30_000);

            Assert.Equal(KeyValueResponseType.Set, answer.Type);
        });

    private static Task Delete(KahunaManager kahuna, IEnumerable<string> keys, CancellationToken ct) =>
        Parallel.ForEachAsync(keys, new ParallelOptions { MaxDegreeOfParallelism = 64, CancellationToken = ct }, async (key, token) =>
        {
            KeyValueWriteAnswer answer = await RetryOnMustRetryAsync(
                () => kahuna.LocateAndTryDeleteKeyValue(HLCTimestamp.Zero, key, KeyValueDurability.Persistent, token),
                static r => r.Type, timeoutMs: 30_000);

            Assert.Equal(KeyValueResponseType.Deleted, answer.Type);
        });

    /// <summary>The value of a key as the leader of its partition answers it, or null for a key that does not exist.</summary>
    private static async Task<string?> Read(KahunaManager kahuna, string key, CancellationToken ct)
    {
        (KeyValueResponseType type, ReadOnlyKeyValueEntry? entry) = await RetryOnMustRetryAsync(
            () => kahuna.LocateAndTryGetValue(HLCTimestamp.Zero, key, -1, HLCTimestamp.Zero, KeyValueDurability.Persistent, ct).AsTask(),
            static r => r.Item1 == KeyValueResponseType.WaitingForReplication ? KeyValueResponseType.MustRetry : r.Item1, timeoutMs: 30_000);

        if (type == KeyValueResponseType.DoesNotExist)
            return null;

        Assert.Equal(KeyValueResponseType.Get, type);
        return Encoding.UTF8.GetString(entry!.Value!);
    }

    private static async Task Seed(KahunaManager driver, CancellationToken ct)
    {
        await Set(driver, [StayedKey, .. Enumerable.Range(0, RowsOfEachKind).SelectMany(static i => (string[])[Live(i), Gone(i)])], "one", ct);
        await Delete(driver, Enumerable.Range(0, RowsOfEachKind).Select(Gone), ct);
    }

    private readonly record struct Passes(int PagesBefore, int PagesInside);

    /// <summary>Splits the range, runs <paramref name="betweenThePasses"/> between the two passes, and counts the pages that
    /// each pass wrote into the log of the new partition.</summary>
    private static async Task<(SplitOutcome Outcome, Passes Passes)> Split(KahunaManager driver, Func<Task>? betweenThePasses, CancellationToken ct)
    {
        int before = 0, inside = 0;
        bool firstPassDone = false;

        driver.KeyValues.BeforeRangePageReplicated = _ =>
        {
            if (Volatile.Read(ref firstPassDone))
                Interlocked.Increment(ref inside);
            else
                Interlocked.Increment(ref before);
        };

        driver.RangeSplitter.AfterBulkCopy = async () =>
        {
            if (betweenThePasses is not null)
                await betweenThePasses();

            Volatile.Write(ref firstPassDone, true);
        };

        try
        {
            SplitOutcome outcome = await driver.ForceSplitAtKeyAsync(Space, SplitKey, duringQuiesce: null, ct);
            return (outcome, new Passes(before, inside));
        }
        finally
        {
            driver.KeyValues.BeforeRangePageReplicated = null;
            driver.RangeSplitter.AfterBulkCopy = null;
        }
    }

    private static bool HoldsNoStamp(KahunaManager node) =>
        node.RangeMapStore.Current.Descriptors.All(static d => d.QuiesceOwner == HLCTimestamp.Zero && d.QuiescedUntil == HLCTimestamp.Zero);

    [Fact]
    public async Task ARangeThatDoesNotChange_WritesNothingInsideTheQuiesce()
    {
        CancellationToken ct = TestContext.Current.CancellationToken;
        Cluster cluster = await AssembleWithOneRange(ct);

        try
        {
            await Seed(cluster.Driver, ct);

            (SplitOutcome outcome, Passes passes) = await Split(cluster.Driver, betweenThePasses: null, ct);

            Assert.True(outcome.IsSuccess, $"{outcome.Status} {outcome.Detail}");

            // The live rows and the delete records take three pages each.
            Assert.True(passes.PagesBefore >= 6, $"the first pass wrote {passes.PagesBefore} page(s)");
            Assert.Equal(0, passes.PagesInside);

            foreach (int i in (int[])[0, 1, RowsOfEachKind / 2, RowsOfEachKind - 1])
            {
                Assert.Equal("one", await Read(cluster.Driver, Live(i), ct));
                Assert.Null(await Read(cluster.Driver, Gone(i), ct));
            }

            Assert.True(HoldsNoStamp(cluster.Driver));
        }
        finally
        {
            await LeaveCluster(cluster.Rafts[0], cluster.Rafts[1], cluster.Rafts[2]);
        }
    }

    /// <summary>The changes are spread over every page of the range, and the second pass collects them in one page for each
    /// kind of read.</summary>
    [Fact]
    public async Task ChangesSpreadOverTheRange_AreTheOnlyRowsInsideTheQuiesce()
    {
        CancellationToken ct = TestContext.Current.CancellationToken;
        Cluster cluster = await AssembleWithOneRange(ct);

        try
        {
            await Seed(cluster.Driver, ct);

            int[] overwritten = [.. Enumerable.Range(0, 30).Select(static i => i * 20)];
            int[] deleted = [.. overwritten.Select(static i => i + 1)];
            int[] created = [.. overwritten.Select(static i => i + 2)];

            (SplitOutcome outcome, Passes passes) = await Split(cluster.Driver, async () =>
            {
                // The hold keeps the rows of the copy on every node, and it does not refuse these writes.
                foreach ((IRaft raft, KahunaManager node) in cluster.Rafts.Zip(cluster.Nodes))
                {
                    await WaitUntilAsync(() => node.RangeMapStore.Current.Find(Space, SplitKey) is { IsCopyHold: true, QuiesceStartKey: SplitKey }, timeoutMs: 30_000);

                    // Each node hosts the new partition, and must confirm its map before an install of the source.
                    Assert.True(ConfirmedRangeMapAccess.ForNode(raft, NodeClock.System, TimeSpan.Zero).HostsPartitionWithNoRange(node.RangeMapStore.Current));
                }

                await Set(cluster.Driver, overwritten.Select(Live), "two", ct);
                await Delete(cluster.Driver, deleted.Select(Live), ct);
                await Set(cluster.Driver, created.Select(Gone), "two", ct);
            }, ct);

            Assert.True(outcome.IsSuccess, $"{outcome.Status} {outcome.Detail}");
            Assert.Equal(2, passes.PagesInside);

            for (int i = 0; i < RowsOfEachKind; i++)
            {
                string? live = overwritten.Contains(i) ? "two" : deleted.Contains(i) ? null : "one";

                Assert.Equal(live, await Read(cluster.Driver, Live(i), ct));
                Assert.Equal(created.Contains(i) ? "two" : null, await Read(cluster.Driver, Gone(i), ct));
            }

            foreach ((IRaft raft, KahunaManager node) in cluster.Rafts.Zip(cluster.Nodes))
            {
                await WaitUntilAsync(() => node.RangeMapStore.Current.Find(Space, SplitKey)?.PartitionId == outcome.NewPartitionId, timeoutMs: 30_000);
                Assert.False(ConfirmedRangeMapAccess.ForNode(raft, NodeClock.System, TimeSpan.Zero).HostsPartitionWithNoRange(node.RangeMapStore.Current));
            }
        }
        finally
        {
            await LeaveCluster(cluster.Rafts[0], cluster.Rafts[1], cluster.Rafts[2]);
        }
    }

    /// <summary>
    /// Without the hold, a node can remove rows of the first pass, and the second pass does not write them again. So the
    /// split stops before the quiesce, the range stays on the source and accepts writes, and a later split succeeds.
    /// </summary>
    [Fact]
    public async Task ASplitWhoseCopyHoldIsGone_IsRefused_AndTheRangeStaysOpen()
    {
        CancellationToken ct = TestContext.Current.CancellationToken;
        Cluster cluster = await AssembleWithOneRange(ct);

        try
        {
            await Set(cluster.Driver, [StayedKey, Live(1), Live(2)], "one", ct);

            (SplitOutcome refused, Passes passes) = await Split(cluster.Driver, async () =>
            {
                HLCTimestamp hold = cluster.Driver.RangeMapStore.Current.Find(Space, SplitKey)!.QuiesceOwner;
                Assert.NotEqual(HLCTimestamp.Zero, hold);
                Assert.True(await cluster.Driver.RangeMapStore.ReleaseQuiesceAsync(hold, ct));
            }, ct);

            Assert.Equal(SplitStatus.QuiesceFailed, refused.Status);
            Assert.Equal(0, passes.PagesInside);

            RangeDescriptor range = Assert.Single(cluster.Driver.RangeMapStore.Current.Descriptors);
            Assert.Equal(SourcePartition, range.PartitionId);
            Assert.True(HoldsNoStamp(cluster.Driver));

            await Set(cluster.Driver, [Live(1)], "two", ct);

            (SplitOutcome outcome, _) = await Split(cluster.Driver, betweenThePasses: null, ct);
            Assert.True(outcome.IsSuccess, $"{outcome.Status} {outcome.Detail}");
            Assert.Equal("two", await Read(cluster.Driver, Live(1), ct));
            Assert.Equal("one", await Read(cluster.Driver, Live(2), ct));
        }
        finally
        {
            await LeaveCluster(cluster.Rafts[0], cluster.Rafts[1], cluster.Rafts[2]);
        }
    }

    [Fact]
    public async Task ASplitThatFailsDuringTheFirstPass_LeavesNoHold()
    {
        CancellationToken ct = TestContext.Current.CancellationToken;
        Cluster cluster = await AssembleWithOneRange(ct);

        try
        {
            await Set(cluster.Driver, [StayedKey, Live(1)], "one", ct);

            await Assert.ThrowsAsync<InvalidOperationException>(() => Split(
                cluster.Driver, static () => throw new InvalidOperationException("the split stops here"), ct));

            Assert.True(HoldsNoStamp(cluster.Driver));
            Assert.False(cluster.Driver.RangeMapStore.HasAbandonedQuiesce());
        }
        finally
        {
            await LeaveCluster(cluster.Rafts[0], cluster.Rafts[1], cluster.Rafts[2]);
        }
    }
}
