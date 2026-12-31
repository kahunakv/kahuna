using System.Collections.Concurrent;
using System.Globalization;
using System.Text;
using Kahuna.Server.KeyValues;
using Kahuna.Server.KeyValues.Ranges;
using Kahuna.Server.KeyValues.Transactions;
using Kahuna.Server.KeyValues.Transactions.Data;
using Kahuna.Shared.Communication.Rest;
using Kahuna.Shared.KeyValue;
using Kommander;
using Kommander.Data;
using Kommander.Time;

namespace Kahuna.Server.Tests;

/// <summary>
/// Transactions that scan a range under a Shared range lock, validate their reads, and commit in one durable round.
/// No apply can judge a predicate, so the round depends on the term of the lock and on its lease. Each test puts one
/// event between two steps of the commit (a leader change, the end of the lease, a range split, a write into the
/// range) and checks that no phantom and no write skew commits.
/// </summary>
public sealed partial class TestOnePhaseApplyTimeGateCluster
{
    private const string OnePhaseGateMetric = "kahuna.durable_tx.one_phase_gate";

    private const int LongLeaseMs = 60_000;

    /// <summary>A name for a key space whose keys are on <paramref name="partition"/>, or on another one.</summary>
    private static string SpaceRoutedTo(KahunaManager manager, string prefix, int partition, bool on = true)
    {
        string key = KeyRoutedTo(manager, prefix + Guid.NewGuid().ToString("N")[..6] + "-", partition, on);
        return key[..key.LastIndexOf('/')];
    }

    private static async Task<TransactionHandle> StartOptimistic(KahunaManager session, string coordinatorKey, CancellationToken ct)
    {
        (KeyValueResponseType type, TransactionHandle handle) = await RetryOnMustRetryAsync(
            () => session.LocateAndStartTransaction(
                new KeyValueTransactionOptions
                {
                    CoordinatorKey = coordinatorKey,
                    Locking = KeyValueTransactionLocking.Optimistic,
                    ReadValidation = ReadValidation.TrackAndValidate,
                    AsyncRelease = true,
                    Timeout = 60_000
                }, ct), r => r.Item1);
        Assert.Equal(KeyValueResponseType.Set, type);
        return handle;
    }

    /// <summary>Takes a Shared lock over the whole key space.</summary>
    private static async Task<KeyValueResponseType> LockSpace(
        KahunaManager session, TransactionHandle handle, string space, int leaseMs, CancellationToken ct,
        KeyValueDurability durability = KeyValueDurability.Persistent)
    {
        (KeyValueResponseType type, _) = await session.LocateAndTryAcquireRangeLock(
            handle.TransactionId, space, null, true, null, false, leaseMs, durability, RangeLockMode.Shared, ct,
            coordinatorKey: handle.CoordinatorKey, operationId: TransactionOperationId.NewRandom());
        return type;
    }

    /// <summary>Scans the whole key space in the transaction, and answers the rows, or null when the scan is refused.</summary>
    private static async Task<List<(string Key, string Value)>?> ScanSpace(KahunaManager session, TransactionHandle handle, string space, CancellationToken ct)
    {
        List<(string, string)> rows = [];
        string? after = null;

        while (true)
        {
            KeyValueGetByRangeResult page = await session.LocateAndGetByRange(
                handle.TransactionId, space, after, after is null, null, false, 100, HLCTimestamp.Zero, KeyValueDurability.Persistent, ct,
                coordinatorKey: handle.CoordinatorKey, operationId: handle.TransactionId == HLCTimestamp.Zero ? default : TransactionOperationId.NewRandom());

            if (page.Type != KeyValueResponseType.Get)
                return null;

            foreach ((string key, ReadOnlyKeyValueEntry entry) in page.Items)
                rows.Add((key, Encoding.UTF8.GetString(entry.Value!)));

            if (!page.HasMore)
                return rows;

            Assert.NotEmpty(page.Items);
            after = page.Items[^1].Item1;
        }
    }

    private static async Task<List<(string Key, string Value)>> LockAndScan(
        KahunaManager session, TransactionHandle handle, string space, int leaseMs, CancellationToken ct)
    {
        Assert.Equal(KeyValueResponseType.Locked, await RetryOnMustRetryAsync(() => LockSpace(session, handle, space, leaseMs, ct), t => t));
        List<(string, string)>? rows = await ScanSpace(session, handle, space, ct);
        Assert.NotNull(rows);
        return rows;
    }

    /// <summary>The rows of a key space as a reader outside every transaction sees them.</summary>
    private static async Task<List<(string Key, string Value)>> CommittedRows(KahunaManager reader, string space, CancellationToken ct)
    {
        List<(string, string)>? rows = null;
        await WaitUntilAsync(async () =>
        {
            rows = await ScanSpace(reader, default, space, ct);
            return rows is not null;
        });
        return rows!;
    }

    /// <summary>One write in its own transaction, sent again until it commits.</summary>
    private static async Task CommitWrite(KahunaManager session, string key, string value)
    {
        KeyValueTransactionResult written = await RetryOnMustRetry(
            session, Encoding.UTF8.GetBytes($"BEGIN SET `{key}` '{value}' COMMIT END"), null, null);
        Assert.Equal(KeyValueResponseType.Set, written.Type);
    }

    /// <summary>Runs <paramref name="body"/> once, in the next commit that reaches the point between its validation and
    /// its proposal, on any node. Later commits, and the retries of this one, pass.</summary>
    private static Func<int> OnceAfterValidation(Cluster cluster, Func<CancellationToken, Task> body)
    {
        DurableTransactionFinalizer[] finalizers = [.. cluster.Managers.Select(static m => m.TransactionCoordinator.DurableFinalizerForTests)];
        int runs = 0;

        foreach (DurableTransactionFinalizer finalizer in finalizers)
        {
            finalizer.TestAfterReadSetValidationHook = async hookCt =>
            {
                foreach (DurableTransactionFinalizer other in finalizers)
                    other.TestAfterReadSetValidationHook = null;

                Interlocked.Increment(ref runs);
                await body(hookCt);
            };
        }

        return () => Volatile.Read(ref runs);
    }

    private static async Task MoveLeadership(Cluster cluster, int partition, int from, int to, CancellationToken ct)
    {
        Assert.Equal(RaftOperationStatus.Success, await cluster.Rafts[from].TransferLeadershipAsync(partition, $"localhost:{8001 + to}", ct));
        await WaitUntilAsync(async () => await cluster.Rafts[to].AmILeaderIfHosted(partition, ct), timeoutMs: 30_000);

        foreach (IRaft raft in cluster.Rafts)
            await WaitUntilAsync(async () => await raft.WaitForLeader(partition, ct) == $"localhost:{8001 + to}", timeoutMs: 30_000);
    }

    // ── which locks keep the bundle open ──────────────────────────────────────────

    /// <summary>
    /// A transaction scans a range under a Shared lock, inserts a row into it and updates a row that it scanned. All of
    /// it is on the anchor partition, so the commit takes one round. A later insert into the range is free.
    /// </summary>
    [Fact]
    public async Task ScanUnderARangeLock_CommitsInOneRound()
    {
        CancellationToken ct = TestContext.Current.CancellationToken;
        Cluster cluster = await Assemble(applyTimeValidation: true, config => config.StagedWriteIntentLeaseMs = 30_000);

        try
        {
            await RunUnderStableLeadership(cluster.Rafts[0], Partitions, async () =>
            {
                const int partition = 1;
                int leader = await cluster.LeaderIndexOf(partition, ct);
                KahunaManager coordinator = cluster.Managers[leader];
                string space = SpaceRoutedTo(coordinator, "atv-scan", partition);

                for (int i = 0; i < 5; i++)
                    await SeedDurable(cluster, $"{space}/a{i}", "seed");

                cluster.Taps[leader].ResetCounts();
                TransactionHandle handle = await StartOptimistic(coordinator, KeyRoutedTo(coordinator, "atv-coord", partition), ct);
                Assert.Equal(5, (await LockAndScan(coordinator, handle, space, LongLeaseMs, ct)).Count);
                await Write(coordinator, handle, $"{space}/a2", "updated", ct);
                await Write(coordinator, handle, $"{space}/b", "inserted", ct);

                using (MetricCapture gate = MetricCapture.OfThisFlow("outcome", OnePhaseGateMetric))
                {
                    Assert.Equal(KeyValueResponseType.Committed, (await coordinator.LocateAndCommitTransaction(handle, ct)).Type);
                    Assert.Equal(1, gate.Total(OnePhaseGateMetric, "entered"));
                }

                Assert.Equal(1, cluster.Taps[leader].OnePhaseBundles);
                Assert.Equal(0, cluster.Taps[leader].TwoPhaseAnchorBundles);
                await AssertRecordOnEveryReplica(cluster, handle, TransactionDecision.Commit, rejectedBundles: 0);

                await CommitWrite(coordinator, $"{space}/c", "later");
                Assert.Equal(["seed", "seed", "updated", "seed", "seed", "inserted", "later"],
                    (await CommittedRows(coordinator, space, ct)).Select(static row => row.Value));

                // The later row has the higher commit timestamp, so a snapshot between the two shows the scan's writes only.
                (_, ReadOnlyKeyValueEntry? inserted) = await coordinator.LocateAndTryGetValue(
                    HLCTimestamp.Zero, $"{space}/b", -1, HLCTimestamp.Zero, KeyValueDurability.Persistent, ct);
                foreach (KahunaManager reader in cluster.Managers)
                {
                    KeyValueGetByRangeResult snapshot = await reader.LocateAndGetByRange(
                        HLCTimestamp.Zero, space, null, true, null, false, 100, inserted!.LastModified, KeyValueDurability.Persistent, ct);
                    Assert.Equal(["seed", "seed", "updated", "seed", "seed", "inserted"], snapshot.Items.Select(static row => Encoding.UTF8.GetString(row.Item2.Value!)));
                }
            });
        }
        finally
        {
            await cluster.Leave();
        }
    }

    /// <summary>
    /// A lock that one round cannot fence keeps two rounds, the metric names the reason, and the commit is the same.
    /// </summary>
    [Theory]
    [InlineData("lock_off_partition")]
    [InlineData("non_persistent_read")]
    [InlineData("predicate_read")]
    [InlineData("reads_too_large")]
    public async Task ALockThatOneRoundCannotFence_KeepsTwoRounds(string outcome)
    {
        CancellationToken ct = TestContext.Current.CancellationToken;
        Cluster cluster = await Assemble(applyTimeValidation: true, config =>
        {
            config.StagedWriteIntentLeaseMs = 30_000;
            config.MaxKeyBytes = 0;
        });

        try
        {
            await RunUnderStableLeadership(cluster.Rafts[0], Partitions, async () =>
            {
                const int partition = 1;
                int leader = await cluster.LeaderIndexOf(partition, ct);
                KahunaManager coordinator = cluster.Managers[leader];
                string space = SpaceRoutedTo(coordinator, "atv-gate", partition);

                TransactionHandle handle = await StartOptimistic(coordinator, KeyRoutedTo(coordinator, "atv-coord", partition), ct);

                switch (outcome)
                {
                    case "lock_off_partition":
                        await LockAndScan(coordinator, handle, SpaceRoutedTo(coordinator, "atv-apart", partition, on: false), LongLeaseMs, ct);
                        break;

                    case "non_persistent_read":
                        Assert.Equal(KeyValueResponseType.Locked, await LockSpace(coordinator, handle, space, LongLeaseMs, ct, KeyValueDurability.Ephemeral));
                        break;

                    case "predicate_read":
                        // A second lock on the partition of the first one, granted by a node that reports no term.
                        await LockAndScan(coordinator, handle, space, LongLeaseMs, ct);
                        await RecordLockWithNoTerm(coordinator, handle, space, ct);
                        break;

                    case "reads_too_large":
                        for (int i = 0; i < 6; i++)
                        {
                            (KeyValueResponseType read, _) = await coordinator.LocateAndTryGetValue(
                                handle.TransactionId, $"{space}/{i}" + new string('k', 200_000), -1, HLCTimestamp.Zero, KeyValueDurability.Persistent, ct,
                                coordinatorKey: handle.CoordinatorKey, operationId: TransactionOperationId.NewRandom());
                            Assert.Equal(KeyValueResponseType.DoesNotExist, read);
                        }

                        break;
                }

                await Write(coordinator, handle, $"{space}/b", "inserted", ct);
                cluster.Taps[leader].ResetCounts();

                using (MetricCapture gate = MetricCapture.OfThisFlow("outcome", OnePhaseGateMetric))
                {
                    Assert.Equal(KeyValueResponseType.Committed, (await coordinator.LocateAndCommitTransaction(handle, ct)).Type);
                    Assert.Equal((outcome, 1d), (outcome, gate.Total(OnePhaseGateMetric, outcome)));
                }

                Assert.Equal(0, cluster.Taps[leader].OnePhaseBundles);
                Assert.Equal(1, cluster.Taps[leader].TwoPhaseAnchorBundles);
                Assert.Equal("inserted", await ReadValue(cluster.Managers[(leader + 1) % 3], $"{space}/b", ct));
            });
        }
        finally
        {
            await cluster.Leave();
        }
    }

    /// <summary>Tells the coordinator of a range lock as a node that predates the term report does.</summary>
    private static async Task RecordLockWithNoTerm(KahunaManager coordinator, TransactionHandle handle, string space, CancellationToken ct)
    {
        TransactionOperationId operation = TransactionOperationId.NewRandom();
        (OperationRegistrationOutcome registered, _, _, _, _, _) = await coordinator.LocateAndBeginOperation(
            handle.CoordinatorKey, handle.TransactionId, operation, OperationKind.RangeLock, (byte[]?)null, ct);
        Assert.Equal(OperationRegistrationOutcome.New, registered);

        (KeyValueResponseType completed, _) = await coordinator.LocateAndCompleteOperation(
            handle.CoordinatorKey, handle.TransactionId, operation,
            new OperationCompletionPayload
            {
                AcquiredRangeLock = (new RangeLockKey(space, "x", true, "y", false, KeyValueDurability.Persistent), RangeLockMode.Shared),
                Durability = KeyValueDurability.Persistent,
                CachedType = KeyValueResponseType.Locked
            }, ct);
        Assert.NotEqual(KeyValueResponseType.Errored, completed);
    }

    /// <summary>
    /// A transaction with a read becomes older than the history that the commit gate keeps. The gate cannot judge the
    /// read, which is no conflict: the commit continues in two rounds, where the leader of the key validates the read.
    /// It commits when the read did not move, and it aborts when it did.
    /// </summary>
    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task ReadThatTheGateCannotJudge_IsValidatedInTwoRounds(bool moved)
    {
        CancellationToken ct = TestContext.Current.CancellationToken;
        Cluster cluster = await Assemble(applyTimeValidation: true, config =>
        {
            config.StagedBaseFenceRetentionMs = 1_000;
            config.StagedWriteIntentLeaseMs = 60_000;
        });

        try
        {
            await RunUnderStableLeadership(cluster.Rafts[0], Partitions, async () =>
            {
                const int partition = 1;
                int leader = await cluster.LeaderIndexOf(partition, ct);
                KahunaManager coordinator = cluster.Managers[leader];
                string read = KeyRoutedTo(coordinator, "atv-old-read", partition), written = KeyRoutedTo(coordinator, "atv-old-write", partition);
                await SeedDurable(cluster, read, "1");

                (TransactionHandle handle, _) = await StartAndRead(coordinator, KeyRoutedTo(coordinator, "atv-coord", partition), read, ct);
                await Write(coordinator, handle, written, "2", ct);

                await Task.Delay(1_200, ct);
                await SeedDurable(cluster, KeyRoutedTo(coordinator, "atv-old-other", partition), "1");
                foreach (KahunaManager manager in cluster.Managers)
                    await WaitUntilAsync(() => manager.DurablePreparedIntentStore.GetLedgerWatermark(partition).L > handle.TransactionId.L + 1_000);

                OnceAfterValidation(cluster, _ => moved ? CommitWrite(coordinator, read, "moved") : Task.CompletedTask);
                cluster.Taps[leader].ResetCounts();

                using MetricCapture fallbacks = MetricCapture.OfThisFlow("reason", "kahuna.durable_tx.one_phase_fallbacks");
                KeyValueResponseType outcome = await CommitToTerminal(coordinator, handle, ct);

                Assert.Equal(moved ? KeyValueResponseType.Aborted : KeyValueResponseType.Committed, outcome);
                Assert.Equal(moved ? 2 : 1, cluster.Taps[leader].OnePhaseBundles); // The write that moves the read is a bundle too.
                Assert.Equal(1, fallbacks.Total("kahuna.durable_tx.one_phase_fallbacks", "read_unverified"));

                foreach (KahunaManager manager in cluster.Managers)
                    await WaitUntilAsync(() => manager.DurableTransactionRecordStore.Get(handle.TransactionId, 1) is { IsTerminal: true });

                if (moved)
                    await AssertAbsent(cluster, written, ct);
                else
                    Assert.Equal("2", await ReadValue(cluster.Managers[(leader + 1) % 3], written, ct));
            });
        }
        finally
        {
            await cluster.Leave();
        }
    }

    // ── a leader change under the lock ────────────────────────────────────────────

    /// <summary>
    /// The partition changes leader after the lock proof and before the append. The new leader never held the lock, so
    /// it admits an insert into the scanned range. It refuses the bundle, which carries the term of the lock, and the
    /// transaction does not commit over the phantom.
    /// </summary>
    [Fact]
    public async Task LeaderChangeBetweenTheValidationAndTheAppend_WithAnInsertIntoTheRange_RefusesTheCommit()
    {
        CancellationToken ct = TestContext.Current.CancellationToken;
        Cluster cluster = await Assemble(applyTimeValidation: true, config => config.StagedWriteIntentLeaseMs = 30_000);

        try
        {
            const int partition = 1;
            int leader = await cluster.LeaderIndexOf(partition, ct);
            int successor = (leader + 1) % 3;
            KahunaManager coordinator = cluster.Managers[leader];
            string space = SpaceRoutedTo(coordinator, "atv-lead", partition);
            string counted = KeyRoutedTo(coordinator, "atv-count", partition);
            await SeedDurable(cluster, $"{space}/a", "seed");

            TransactionHandle handle = await StartOptimistic(coordinator, KeyRoutedTo(coordinator, "atv-coord", partition, on: false), ct);
            int count = (await LockAndScan(coordinator, handle, space, LongLeaseMs, ct)).Count;
            await Write(coordinator, handle, counted, count.ToString(CultureInfo.InvariantCulture), ct);

            Func<int> runs = OnceAfterValidation(cluster, async hookCt =>
            {
                await MoveLeadership(cluster, partition, leader, successor, hookCt);
                await CommitWrite(cluster.Managers[successor], $"{space}/phantom", "phantom");
            });

            long refusals = DurableTransactionMetrics.OnePhaseBundleTermFenceRefusalsCount;
            Assert.Equal(KeyValueResponseType.Aborted, await CommitToTerminal(coordinator, handle, ct));

            Assert.Equal(1, runs());
            Assert.True(DurableTransactionMetrics.OnePhaseBundleTermFenceRefusalsCount > refusals, "the new leader has to refuse the bundle before the append");
            Assert.Equal(["seed", "phantom"], (await CommittedRows(cluster.Managers[successor], space, ct)).Select(static row => row.Value));
            await AssertAbsent(cluster, counted, ct);
        }
        finally
        {
            await cluster.Leave();
        }
    }

    /// <summary>
    /// The proposal of the bundle stalls, the partition gets a later term, another transaction inserts into the scanned
    /// range, and then the proposal arrives. The log refuses an append in another term. A bundle from a node that
    /// predates that fence gets into the log, and every replica refuses its commit at apply.
    /// </summary>
    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task StalledBundleThatArrivesInALaterTerm_AfterAnInsertIntoTheRange_NeverCommits(bool fencedAppend)
    {
        CancellationToken ct = TestContext.Current.CancellationToken;
        Cluster cluster = await Assemble(applyTimeValidation: true, config => config.StagedWriteIntentLeaseMs = 30_000);

        try
        {
            const int partition = 1;
            int leader = await cluster.LeaderIndexOf(partition, ct);
            int other = (leader + 1) % 3;
            KahunaManager coordinator = cluster.Managers[leader];
            string space = SpaceRoutedTo(coordinator, "atv-late", partition);
            string counted = KeyRoutedTo(coordinator, "atv-count", partition);
            await SeedDurable(cluster, $"{space}/a", "seed");

            TransactionHandle handle = await StartOptimistic(coordinator, KeyRoutedTo(coordinator, "atv-coord", partition, on: false), ct);
            int count = (await LockAndScan(coordinator, handle, space, LongLeaseMs, ct)).Count;
            await Write(coordinator, handle, counted, count.ToString(CultureInfo.InvariantCulture), ct);

            BatchTap holder = await StallCommit(cluster, coordinator, handle, ct);

            // The same node leads again, in a later term and with no lock.
            await MoveLeadership(cluster, partition, leader, other, ct);
            await MoveLeadership(cluster, partition, other, leader, ct);
            await CommitWrite(coordinator, $"{space}/phantom", "phantom");

            holder.ReplayWithoutTermFence = !fencedAppend;
            await Heal(cluster, holder, coordinator, partition);
            Assert.Equal(fencedAppend ? 1 : 0, holder.RefusedReplays);

            if (!fencedAppend)
                await AssertBundleRejectedOnEveryReplica(cluster, handle);

            Assert.Equal(KeyValueResponseType.Aborted, await CommitToTerminal(coordinator, handle, ct));
            Assert.Equal(["seed", "phantom"], (await CommittedRows(coordinator, space, ct)).Select(static row => row.Value));
            await AssertAbsent(cluster, counted, ct);
        }
        finally
        {
            await cluster.Leave();
        }
    }

    private static async Task AssertAbsent(Cluster cluster, string key, CancellationToken ct)
    {
        foreach (KahunaManager reader in cluster.Managers)
        {
            (KeyValueResponseType type, _) = await RetryOnMustRetryAsync(
                () => reader.LocateAndTryGetValue(HLCTimestamp.Zero, key, -1, HLCTimestamp.Zero, KeyValueDurability.Persistent, ct).AsTask(), r => r.Item1);
            Assert.Equal(KeyValueResponseType.DoesNotExist, type);
        }
    }

    // ── the end of the lease, in the same term ────────────────────────────────────

    /// <summary>
    /// The lease of the lock ends and another transaction inserts into the scanned range, with no leader change. Before
    /// the validation, the lock proof finds the lapse. After it, the leader finds the lapse before it appends the
    /// bundle, and the lock proof of the next attempt names it.
    /// </summary>
    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task LeaseThatEndsBeforeTheAppend_WithAnInsertIntoTheRange_RefusesTheCommit(bool afterTheValidation)
    {
        CancellationToken ct = TestContext.Current.CancellationToken;
        Cluster cluster = await Assemble(applyTimeValidation: true, config => config.StagedWriteIntentLeaseMs = 60_000);

        try
        {
            await RunUnderStableLeadership(cluster.Rafts[0], Partitions, async () =>
            {
                const int partition = 1;
                int leader = await cluster.LeaderIndexOf(partition, ct);
                KahunaManager coordinator = cluster.Managers[leader];
                string space = SpaceRoutedTo(coordinator, "atv-lapse", partition);
                string counted = KeyRoutedTo(coordinator, "atv-count", partition);
                await SeedDurable(cluster, $"{space}/a", "seed");

                int leaseMs = (int)(1_500 * TimingScale);
                TransactionHandle handle = await StartOptimistic(coordinator, KeyRoutedTo(coordinator, "atv-coord", partition), ct);
                int count = (await LockAndScan(coordinator, handle, space, leaseMs, ct)).Count;
                await Write(coordinator, handle, counted, count.ToString(CultureInfo.InvariantCulture), ct);

                async Task InsertAfterTheLapse(CancellationToken token)
                {
                    await Task.Delay(leaseMs + 200, token);
                    await CommitWrite(coordinator, $"{space}/phantom", "phantom");
                }

                Func<int>? runs = null;
                if (afterTheValidation)
                    runs = OnceAfterValidation(cluster, InsertAfterTheLapse);
                else
                    await InsertAfterTheLapse(ct);

                cluster.Taps[leader].ResetCounts();
                using MetricCapture refusals = new("", "kahuna.durable_tx.lapsed_lock_propose_refusals");

                TransactionCommitAnswer answer = await coordinator.LocateAndCommitTransaction(handle, ct);
                Assert.Equal(afterTheValidation ? KeyValueResponseType.MustRetry : KeyValueResponseType.Aborted, answer.Type);
                Assert.Equal(afterTheValidation ? 1 : 0, refusals.Total("kahuna.durable_tx.lapsed_lock_propose_refusals", ""));

                if (afterTheValidation)
                {
                    Assert.Equal(1, runs!());
                    answer = await coordinator.LocateAndCommitTransaction(handle, ct);
                    Assert.Equal(KeyValueResponseType.Aborted, answer.Type);
                }

                Assert.Equal(CommitRefusalClass.LostLock, answer.Refusal);
                Assert.Equal(["seed", "phantom"], (await CommittedRows(coordinator, space, ct)).Select(static row => row.Value));
                await AssertAbsent(cluster, counted, ct);
            });
        }
        finally
        {
            await cluster.Leave();
        }
    }

    /// <summary>
    /// One transaction scans a range and writes a key. The other one read that key and writes into the range. The lease
    /// of the scan lock ends after the first one validated, so the lock does not stop the second one. Its own validation
    /// meets the claimed write of the first one, and at most one of them commits.
    /// </summary>
    [Fact]
    public async Task ScanOnOneSideAndPointReadOnTheOther_AfterTheLeaseEnds_DoNotBothCommit()
    {
        CancellationToken ct = TestContext.Current.CancellationToken;
        Cluster cluster = await Assemble(applyTimeValidation: true, config => config.StagedWriteIntentLeaseMs = 60_000);

        try
        {
            await RunUnderStableLeadership(cluster.Rafts[0], Partitions, async () =>
            {
                const int partition = 1;
                int leader = await cluster.LeaderIndexOf(partition, ct);
                KahunaManager coordinator = cluster.Managers[leader];
                string space = SpaceRoutedTo(coordinator, "atv-cross", partition);
                string point = KeyRoutedTo(coordinator, "atv-point", partition);
                await SeedDurable(cluster, $"{space}/a", "seed");
                await SeedDurable(cluster, point, "seed");

                int leaseMs = (int)(1_500 * TimingScale);
                (TransactionHandle reader, _) = await StartAndRead(coordinator, KeyRoutedTo(coordinator, "atv-coord", partition), point, ct);

                TransactionHandle scanner = await StartOptimistic(coordinator, KeyRoutedTo(coordinator, "atv-coord", partition), ct);
                await LockAndScan(coordinator, scanner, space, leaseMs, ct);
                await Write(coordinator, scanner, point, "scanner", ct);

                KeyValueResponseType readerOutcome = KeyValueResponseType.Errored;
                Func<int> runs = OnceAfterValidation(cluster, async hookCt =>
                {
                    await Task.Delay(leaseMs + 200, hookCt);
                    await Write(coordinator, reader, $"{space}/b", "reader", hookCt);
                    (readerOutcome, _) = await coordinator.LocateAndCommitTransaction(reader, hookCt);
                });

                KeyValueResponseType scannerOutcome = await CommitToTerminal(coordinator, scanner, ct);
                Assert.Equal(1, runs());
                Assert.False(readerOutcome == KeyValueResponseType.Committed && scannerOutcome == KeyValueResponseType.Committed,
                    "each transaction wrote what the other one read, and both committed");
                Assert.NotEqual(KeyValueResponseType.Committed, readerOutcome);
            });
        }
        finally
        {
            await cluster.Leave();
        }
    }

    // ── a range that moves ────────────────────────────────────────────────────────

    /// <summary>
    /// The locked range splits. A split before the commit leaves a part of the range on a partition that granted no
    /// lock, so the commit does not take one round. A split between the validation and the append meets the same rule in
    /// the next attempt, or the bundle was first. Either way the transaction commits only if no row entered the range.
    /// </summary>
    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task LockedRangeThatSplits_NeverCommitsOverAPhantom(bool afterTheValidation)
    {
        CancellationToken ct = TestContext.Current.CancellationToken;
        Cluster cluster = await Assemble(applyTimeValidation: true, config => config.StagedWriteIntentLeaseMs = 60_000);

        try
        {
            string space = "atv-move-" + Guid.NewGuid().ToString("N")[..8];
            Assert.True(await cluster.Managers[0].RegisterKeyRangeAsync(space, ct));
            foreach (KahunaManager manager in cluster.Managers)
                await WaitUntilAsync(() => manager.KeyValues.RangeMapStore.Current.FindIntersecting(space, null, null, false).Count == 1);

            int partition = PartitionOf(cluster.Managers[0], $"{space}/a");
            int leader = await cluster.LeaderIndexOf(partition, ct);
            KahunaManager coordinator = cluster.Managers[leader];

            foreach (string row in (string[])["a", "f", "p", "x"])
                await SeedDurable(cluster, $"{space}/{row}", "seed");

            TransactionHandle handle = await StartOptimistic(coordinator, KeyRoutedTo(coordinator, "atv-coord", partition), ct);
            int count = (await LockAndScan(coordinator, handle, space, LongLeaseMs, ct)).Count;
            Assert.Equal(4, count);
            await Write(coordinator, handle, $"{space}/b", "count4", ct);

            async Task Split(CancellationToken token)
            {
                // A split that meets the claimed write of a commit in flight asks for a retry.
                await WaitUntilAsync(async () =>
                {
                    int meta = await cluster.LeaderIndexOf(RangeMapStore.MetaPartitionId, token);
                    KahunaSplitRangeResponse split = await cluster.Managers[meta].SplitRangeAtKeyWithOutcomeAsync(space, $"{space}/m", token);
                    output.WriteLine($"split: {split.Status}");
                    return split.Success;
                }, timeoutMs: 60_000);
            }

            Task? moving = null;
            if (afterTheValidation)
            {
                // The split waits for the commit that it caught, so the commit does not wait for the split.
                OnceAfterValidation(cluster, async hookCt =>
                {
                    moving = Split(CancellationToken.None);
                    await Task.Delay(500, hookCt);
                });
            }
            else
            {
                await Split(ct);
            }

            // A phantom goes to the half that moves, for as long as the commit is open.
            using CancellationTokenSource stop = CancellationTokenSource.CreateLinkedTokenSource(ct);
            Task<bool> phantom = Task.Run(async () =>
            {
                while (!stop.IsCancellationRequested)
                {
                    KeyValueTransactionResult inserted = await coordinator.TryExecuteTransactionScript(
                        Encoding.UTF8.GetBytes($"BEGIN LET r = GET `{space}/b` SET `{space}/q` 'phantom' COMMIT END"), null, null);
                    if (inserted.Type == KeyValueResponseType.Set)
                        return true;

                    await Task.Delay(20, ct);
                }

                return false;
            }, ct);

            using MetricCapture gate = new("outcome", OnePhaseGateMetric);
            KeyValueResponseType outcome = await CommitToTerminal(coordinator, handle, ct);
            bool insertedDuringTheCommit = phantom.IsCompleted;
            await stop.CancelAsync();
            await phantom;
            if (moving is not null)
                await moving;

            output.WriteLine($"outcome {outcome}, phantom before the end of the commit {insertedDuringTheCommit}, off partition {gate.Total(OnePhaseGateMetric, "lock_off_partition")}");

            if (!afterTheValidation)
                Assert.True(gate.Total(OnePhaseGateMetric, "lock_off_partition") >= 1, "a part of the locked range is on another partition");

            // With both rows there, the transaction has to come first: its commit timestamp is the lower one.
            Dictionary<string, HLCTimestamp> stamps = [];
            foreach (string row in (string[])["b", "q"])
            {
                (KeyValueResponseType type, ReadOnlyKeyValueEntry? entry) = await RetryOnMustRetryAsync(
                    () => coordinator.LocateAndTryGetValue(HLCTimestamp.Zero, $"{space}/{row}", -1, HLCTimestamp.Zero, KeyValueDurability.Persistent, ct).AsTask(), r => r.Item1);
                if (type == KeyValueResponseType.Get)
                    stamps[row] = entry!.LastModified;
            }

            Assert.Equal(outcome == KeyValueResponseType.Committed, stamps.ContainsKey("b"));
            if (stamps.Count == 2)
                Assert.True(stamps["b"] < stamps["q"], $"the scan committed at {stamps["b"]} over a row that committed at {stamps["q"]}");
        }
        finally
        {
            await cluster.Leave();
        }
    }

    // ── many transactions at once ─────────────────────────────────────────────────

    /// <summary>
    /// Every worker counts the rows of one range under a Shared lock and inserts one row with the count that it saw.
    /// In a serial order each count occurs once. Two rows with one count are two scans that did not see each other's
    /// insert. The leader of the partition changes during the load. The leases are short and each commit waits between
    /// its validation and its append, so many locks end in that gap.
    /// </summary>
    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task ConcurrentScansThatEachInsert_NeverSeeTheSameCount(bool staged)
    {
        CancellationToken ct = TestContext.Current.CancellationToken;
        Cluster cluster = await Assemble(applyTimeValidation: true, config =>
        {
            config.StagedWriteIntentLeaseMs = 30_000;
            config.DurableStagedCommit = staged;
        });

        try
        {
            const int partition = 1;
            KahunaManager probe = cluster.Managers[0];
            string space = SpaceRoutedTo(probe, "atv-count", partition);
            string besides = SpaceRoutedTo(probe, "atv-beside", partition, on: false);

            using MetricCapture gate = new("outcome", OnePhaseGateMetric);
            using MetricCapture stagedGate = new("verdict", "kahuna.durable_tx.staged_gate");
            using MetricCapture lapses = new("", "kahuna.durable_tx.lapsed_lock_propose_refusals");

            foreach (KahunaManager manager in cluster.Managers)
                manager.TransactionCoordinator.DurableFinalizerForTests.TestAfterReadSetValidationHook =
                    hookCt => Task.Delay(Random.Shared.Next(4) == 0 ? Random.Shared.Next(20, 120) : 0, hookCt);

            ConcurrentBag<int> answered = [];
            int unknown = 0;
            using CancellationTokenSource load = CancellationTokenSource.CreateLinkedTokenSource(ct);
            load.CancelAfter(TimeSpan.FromSeconds(12));

            async Task Worker(int worker)
            {
                KahunaManager session = cluster.Managers[worker % 3];

                for (int turn = 0; !load.IsCancellationRequested; turn++)
                {
                    TransactionHandle handle = default;
                    bool sent = false;

                    try
                    {
                        (KeyValueResponseType started, handle) = await session.LocateAndStartTransaction(
                            new KeyValueTransactionOptions
                            {
                                Locking = KeyValueTransactionLocking.Optimistic, ReadValidation = ReadValidation.TrackAndValidate, AsyncRelease = true, Timeout = 5_000
                            }, ct);
                        if (started != KeyValueResponseType.Set)
                            continue;

                        List<(string, string)>? rows = null;
                        bool ready = await LockSpace(session, handle, space, Random.Shared.Next(60, 250), ct) == KeyValueResponseType.Locked
                            && (rows = await ScanSpace(session, handle, space, ct)) is not null
                            && await TryWrite(session, handle, $"{space}/{worker}-{turn:D6}", rows!.Count.ToString(CultureInfo.InvariantCulture), ct)
                            && (!staged || await TryWrite(session, handle, $"{besides}/{worker}", rows!.Count.ToString(CultureInfo.InvariantCulture), ct));

                        KeyValueResponseType outcome = KeyValueResponseType.Aborted;
                        if (ready)
                        {
                            sent = true;
                            outcome = await CommitToTerminal(session, handle, ct);
                        }

                        if (outcome == KeyValueResponseType.Committed)
                            answered.Add(rows!.Count);
                        else
                            await session.LocateAndRollbackTransaction(handle, ct);
                    }
                    catch (KahunaServerException)
                    {
                        if (sent)
                            Interlocked.Increment(ref unknown);
                    }

                    await Task.Delay(Random.Shared.Next(5, 60), ct);
                }
            }

            Task movers = Task.Run(async () =>
            {
                while (!load.IsCancellationRequested)
                {
                    await Task.Delay(1_500, ct);
                    int leader = await cluster.LeaderIndexOf(partition, ct);
                    await cluster.Rafts[leader].TransferLeadershipAsync(partition, $"localhost:{8001 + ((leader + 1) % 3)}", ct);
                }
            }, ct);

            await Task.WhenAll([movers, .. Enumerable.Range(0, 5).Select(worker => Task.Run(() => Worker(worker), ct))]);

            foreach (KahunaManager manager in cluster.Managers)
                manager.TransactionCoordinator.DurableFinalizerForTests.TestAfterReadSetValidationHook = null;

            foreach (KahunaManager manager in cluster.Managers)
                await manager.KeyValues.RecoverPreparedIntents(ct);

            int[] counts = [.. (await CommittedRows(probe, space, ct)).Select(static row => int.Parse(row.Value, CultureInfo.InvariantCulture)).Order()];
            output.WriteLine($"{counts.Length} rows, {answered.Count} answered, {unknown} unknown, lapses {lapses.Total("kahuna.durable_tx.lapsed_lock_propose_refusals", "")}, " +
                $"one-phase entered {gate.Total(OnePhaseGateMetric, "entered")}, staged entered {stagedGate.Total("kahuna.durable_tx.staged_gate", "entered")}");

            Assert.True(counts.Length >= 5, "the load has to commit");
            Assert.Equal(Enumerable.Range(0, counts.Length), counts);
            Assert.All(answered, count => Assert.Contains(count, counts));
            Assert.InRange(counts.Length, answered.Count, answered.Count + unknown);
            Assert.True((staged ? stagedGate.Total("kahuna.durable_tx.staged_gate", "entered") : gate.Total(OnePhaseGateMetric, "entered")) >= 1, "the round under test has to run");
        }
        finally
        {
            await cluster.Leave();
        }
    }

    private static async Task<bool> TryWrite(KahunaManager session, TransactionHandle handle, string key, string value, CancellationToken ct) =>
        (await session.LocateAndTrySetKeyValue(
            handle.TransactionId, key, Encoding.UTF8.GetBytes(value), null, -1, KeyValueFlags.None, 0, KeyValueDurability.Persistent, ct,
            coordinatorKey: handle.CoordinatorKey, operationId: TransactionOperationId.NewRandom())).Type == KeyValueResponseType.Set;
}
