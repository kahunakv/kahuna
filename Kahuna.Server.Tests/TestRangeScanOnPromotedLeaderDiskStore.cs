using System.Collections.Concurrent;
using System.Diagnostics;
using Kahuna.Server.KeyValues;
using Kahuna.Server.KeyValues.Transactions.Data;
using Kahuna.Shared.KeyValue;
using Kommander;
using Kommander.Data;
using Kommander.Time;
using Microsoft.Extensions.Logging;

namespace Kahuna.Server.Tests;

/// <summary>
/// Range scans of a key space on a cluster whose nodes keep their data in RocksDB, while transactions change
/// the keys and the leadership of the partition moves from node to node.
///
/// <para>Each logical row owns one key, <c>{space}/{row}.{value}</c>. A transaction moves a row up or down by
/// one: it deletes the row's key and writes the key of the new value, so a row comes back to keys it deleted
/// before. A scan must return, for every row that no transaction touched from before the scan was sent,
/// exactly the key of the value the row holds. A scan at one timestamp must also return exactly one key of
/// every other row, since both writes of a transaction carry one commit timestamp.</para>
///
/// <para>A newly promoted leader holds none of the rows it applied as a follower in memory. It reads them from
/// the store and from the writes still queued for the store. Two defects showed there, both for a few
/// hundred milliseconds after a move and only with the store on disk:</para>
/// <list type="bullet">
///   <item>A scan that read its store page before a flush landed, and looked at the queued writes after the
///   flush pruned them, returned rows as they were up to one flush interval earlier: a deleted key came back,
///   and a key written that recently was absent.</item>
///   <item>A scan at one timestamp lost a row whose transaction committed while the scan read its page: the
///   deleted key had its only revision before the snapshot still queued, so it had no row in the page, and it
///   became resident too late to be in the scan's copy of the resident entries.</item>
/// </list>
/// <para>The flush runs every second here, as on a server.</para>
/// </summary>
public sealed class TestRangeScanOnPromotedLeaderDiskStore : BaseCluster
{
    private const int Nodes = 3;

    private const int Rows = 1_000;

    private const int Writers = 6;

    private static readonly TimeSpan MoveEvery = TimeSpan.FromMilliseconds(700);

    private static readonly TimeSpan RunFor = TimeSpan.FromSeconds(12);

    private readonly ILogger<IRaft> raftLogger;

    private readonly ILogger<IKahuna> kahunaLogger;

    private readonly ITestOutputHelper output;

    public TestRangeScanOnPromotedLeaderDiskStore(ITestOutputHelper outputHelper)
    {
        ILoggerFactory loggerFactory = TestLogFactory.Create(outputHelper, quietKommander: true);
        raftLogger = loggerFactory.CreateLogger<IRaft>();
        kahunaLogger = loggerFactory.CreateLogger<IKahuna>();
        output = outputHelper;
    }

    private static string EndpointOf(int index) => $"localhost:{8001 + index}";

    private static string KeyOf(string space, int row, long value) => $"{space}/{row:D5}.{value:D7}";

    private static double Seconds(long ticks) => (double)ticks / Stopwatch.Frequency;

    /// <param name="atFixedTimestamp">The scans read at a timestamp of the scanning node's clock; otherwise they
    /// read the latest state.</param>
    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task ScanReturnsTheKeyOfEveryQuietRow_WhileLeadershipMoves(bool atFixedTimestamp)
    {
        CancellationToken ct = TestContext.Current.CancellationToken;

        string root = Path.Combine(Path.GetTempPath(), "kahuna-scan-promoted-" + Guid.NewGuid().ToString("N"));
        Directory.CreateDirectory(root);

        (IRaft[] rafts, IKahuna[] kahunas) = await AssembleCluster(
            Nodes, "memory", 1, raftLogger, kahunaLogger,
            configureKahuna: config =>
            {
                config.Storage = "rocksdb";
                config.StoragePath = root;
                config.DirtyObjectsWriterDelay = 1_000;
            });

        KahunaManager[] managers = [.. kahunas.Cast<KahunaManager>()];

        try
        {
            string space = "rows" + Guid.NewGuid().ToString("N")[..8];
            string anchor = "anchor" + Guid.NewGuid().ToString("N")[..8] + "/a";
            int partition = managers[0].KeyValues.LocateDurablePartition(KeyOf(space, 0, 0)).PartitionId;

            for (int row = 0; row < Rows; row++)
            {
                string key = KeyOf(space, row, 0);
                KeyValueResponseType seeded = await RetryOnMustRetryAsync(async () =>
                {
                    (KeyValueResponseType type, _, _) = await managers[0].LocateAndTrySetKeyValue(
                        HLCTimestamp.Zero, key, "v"u8.ToArray(), null, -1, KeyValueFlags.Set, 0, KeyValueDurability.Persistent, ct);
                    return type;
                }, t => t);
                Assert.Equal(KeyValueResponseType.Set, seeded);
            }

            // What the writers know. value[row] is the value the row holds. busyUntil[row] is long.MaxValue while a
            // transaction on the row is open or has no known outcome, and otherwise the time its last one ended.
            long[] value = new long[Rows];
            long[] busyUntil = new long[Rows];

            ConcurrentQueue<string> violations = new();
            int scans = 0, moves = 0;
            long commits = 0;
            Stopwatch clock = Stopwatch.StartNew();
            using CancellationTokenSource stop = CancellationTokenSource.CreateLinkedTokenSource(ct);

            List<Task> work = [];

            for (int w = 0; w < Writers; w++)
            {
                int writer = w;
                work.Add(Task.Run(async () =>
                {
                    Random random = new(writer);
                    KahunaManager session = managers[writer % Nodes];

                    while (!stop.IsCancellationRequested)
                    {
                        // Each writer owns the rows of its residue, so one row has one transaction at a time.
                        int row = random.Next(Rows / Writers) * Writers + writer;
                        long current = value[row];
                        Volatile.Write(ref busyUntil[row], long.MaxValue);

                        // A row moves up or down by one, so it comes back to keys it held and deleted before.
                        long next = current == 0 || random.Next(2) == 0 ? current + 1 : current - 1;

                        if (await MoveRow(session, space, anchor, row, current, next) is not { } committed)
                            continue; // No known outcome: the row stays busy, and no scan is checked against it.

                        if (committed)
                        {
                            Volatile.Write(ref value[row], next);
                            Interlocked.Increment(ref commits);
                        }

                        Volatile.Write(ref busyUntil[row], clock.ElapsedTicks);
                    }
                }, ct));
            }

            for (int n = 0; n < Nodes; n++)
            {
                int node = n;
                work.Add(Task.Run(async () =>
                {
                    RaftManager raft = (RaftManager)rafts[node];
                    Dictionary<int, List<long>> seen = new(Rows);

                    while (!stop.IsCancellationRequested)
                    {
                        long sent = clock.ElapsedTicks;
                        HLCTimestamp readAt = atFixedTimestamp
                            ? raft.HybridLogicalClock.TrySendOrLocalEvent(raft.GetLocalNodeId())
                            : HLCTimestamp.Zero;

                        seen.Clear();

                        try
                        {
                            await foreach ((string key, ReadOnlyKeyValueEntry entry) in managers[node].LocateAndScanRange(
                                HLCTimestamp.Zero, space, null, true, null, false, 512, readAt, KeyValueDurability.Persistent, CancellationToken.None))
                            {
                                if (entry.State is KeyValueState.Deleted or KeyValueState.Undefined || entry.Value is null)
                                    continue;

                                ReadOnlySpan<char> suffix = key.AsSpan(space.Length + 1);
                                int row = int.Parse(suffix[..5]);

                                if (!seen.TryGetValue(row, out List<long>? values))
                                    seen[row] = values = new(1);
                                values.Add(long.Parse(suffix[6..]));
                            }
                        }
                        catch (KahunaServerException)
                        {
                            // A scan that a leadership move refused is sent again.
                            continue;
                        }

                        Interlocked.Increment(ref scans);

                        // A scan at one timestamp holds one key of every row, whatever the transactions do: a
                        // transaction deletes a key and writes the next one at one commit timestamp.
                        if (atFixedTimestamp)
                        {
                            for (int row = 0; row < Rows; row++)
                            {
                                if (seen.TryGetValue(row, out List<long>? keys) && keys.Count == 1)
                                    continue;

                                violations.Enqueue(
                                    $"node {node}, scan at {readAt} sent at {Seconds(sent):F3} s, answered at {Seconds(clock.ElapsedTicks):F3} s: row {row} has " +
                                    $"{keys?.Count ?? 0} key(s) [{(keys is null ? "" : string.Join(", ", keys))}] at one timestamp; the writers hold it at {Volatile.Read(ref value[row])}, busy until {Seconds(Volatile.Read(ref busyUntil[row])):F3}");
                            }
                        }

                        for (int row = 0; row < Rows; row++)
                        {
                            // The value is read on both sides of the busy mark, so a transaction that begins and
                            // ends between the reads is seen as a changed value.
                            long before = Volatile.Read(ref value[row]);
                            long quietSince = Volatile.Read(ref busyUntil[row]);
                            long after = Volatile.Read(ref value[row]);

                            if (quietSince >= sent || before != after)
                                continue;

                            seen.TryGetValue(row, out List<long>? values);
                            if (values is { Count: 1 } && values[0] == before)
                                continue;

                            violations.Enqueue(
                                $"node {node}, scan sent at {Seconds(sent):F3} s: row {row} holds {before} since {Seconds(quietSince):F3} s " +
                                $"({Seconds(sent - quietSince) * 1000:F0} ms before the scan), and the scan returned [{(values is null ? "" : string.Join(", ", values))}]");
                        }
                    }
                }, ct));
            }

            work.Add(Task.Run(async () =>
            {
                while (!stop.IsCancellationRequested)
                {
                    try
                    {
                        await Task.Delay(MoveEvery, stop.Token);
                    }
                    catch (OperationCanceledException)
                    {
                        break;
                    }

                    for (int i = 0; i < Nodes; i++)
                    {
                        if (!await rafts[i].AmILeaderQuick(partition))
                            continue;

                        if (await rafts[i].TransferLeadershipAsync(partition, EndpointOf((i + 1) % Nodes), CancellationToken.None) == RaftOperationStatus.Success)
                            Interlocked.Increment(ref moves);

                        break;
                    }
                }
            }, ct));

            await Task.Delay(RunFor, ct);
            await stop.CancelAsync();
            await Task.WhenAll(work);

            output.WriteLine($"scans {scans}, leadership moves {moves}, commits {commits}, violations {violations.Count}");
            foreach (string violation in violations.Take(20))
                output.WriteLine(violation);

            Assert.True(scans > 100, $"the scans must have run, {scans} did");
            Assert.True(moves > 8, $"the leadership must have moved, {moves} moves");
            Assert.True(commits > 1_000, $"the writers must have committed, {commits} commits");
            Assert.Empty(violations);
        }
        finally
        {
            await LeaveCluster(rafts[0], rafts[1], rafts[2]);

            try
            {
                Directory.Delete(root, recursive: true);
            }
            catch (IOException)
            {
                // A store that is still closing keeps its files. The directory is under the temp path.
            }
        }
    }

    /// <summary>
    /// One optimistic transaction that deletes the row's key at <paramref name="current"/> and writes its key at
    /// <paramref name="next"/>. True when it committed, false when it did not, and null when it has no known outcome.
    /// </summary>
    private static async Task<bool?> MoveRow(KahunaManager session, string space, string anchor, int row, long current, long next)
    {
        CancellationToken none = CancellationToken.None;

        (KeyValueResponseType startType, TransactionHandle handle) = await session.LocateAndStartTransaction(
            new KeyValueTransactionOptions
            {
                CoordinatorKey = anchor,
                Locking = KeyValueTransactionLocking.Optimistic,
                AsyncRelease = true,
                Timeout = 30_000
            }, none);

        if (startType != KeyValueResponseType.Set)
            return false;

        KeyValueWriteAnswer deleted = await session.LocateAndTryDeleteKeyValue(
            handle.TransactionId, KeyOf(space, row, current), KeyValueDurability.Persistent, none,
            coordinatorKey: handle.CoordinatorKey, operationId: TransactionOperationId.NewRandom());

        KeyValueWriteAnswer written = default;
        if (deleted.Type == KeyValueResponseType.Deleted)
            written = await session.LocateAndTrySetKeyValue(
                handle.TransactionId, KeyOf(space, row, next), "v"u8.ToArray(), null, -1,
                KeyValueFlags.None, 0, KeyValueDurability.Persistent, none,
                coordinatorKey: handle.CoordinatorKey, operationId: TransactionOperationId.NewRandom());

        if (deleted.Type != KeyValueResponseType.Deleted || written.Type != KeyValueResponseType.Set)
        {
            // A rollback that is not confirmed leaves the transaction to its timeout, and the row with no outcome.
            KeyValueResponseType rolledBack = await session.LocateAndRollbackTransaction(handle, none);
            return rolledBack == KeyValueResponseType.RolledBack ? false : null;
        }

        // A commit with no answer is asked again until the transaction has an outcome.
        for (int attempt = 0; attempt < 200; attempt++)
        {
            TransactionCommitAnswer commit = await session.LocateAndCommitTransaction(handle, none);

            if (commit.Type == KeyValueResponseType.Committed)
                return true;

            if (commit.Type is KeyValueResponseType.Aborted or KeyValueResponseType.RolledBack)
                return false;

            await Task.Delay(50, none);
        }

        return null;
    }
}
