using System.Diagnostics.CodeAnalysis;
using System.Text;
using Kahuna.Server.KeyValues;
using Kahuna.Server.KeyValues.Transactions;
using Kahuna.Server.KeyValues.Transactions.Data;
using Kahuna.Server.KeyValues.Writes;
using Kahuna.Server.Replication;
using Kahuna.Server.Replication.Protos;
using Kahuna.Shared.KeyValue;
using Kommander;
using Kommander.Data;
using Kommander.Time;
using Microsoft.Extensions.Logging;

namespace Kahuna.Server.Tests;

/// <summary>
/// The one-phase bundled commit with apply-time validation on a three-node in-memory cluster: which
/// transactions take the bundle under <c>OnePhaseApplyTimeValidation</c>, and what a bundle that stalls and
/// applies after a competitor moved its base or a read decides — on every replica, deterministically, with a
/// truthful outcome for the client.
///
/// <para>The stall and the heal are modeled as in <see cref="TestOnePhaseBundledCommitGate"/>: a per-node tap
/// over the write aggregator's batch executor captures-and-fails the record-carrying batches while armed (a
/// proposal whose acknowledgement was lost), then replays them through the real executor immediately ahead of
/// the next record-carrying batch (the healed partition delivering the stalled entry in log order). The tap
/// also counts the bundle shapes it sees, which is how a test tells a one-phase bundle
/// ([record init, prepare, decision], or one bundle entry that carries the three) from a two-phase anchor bundle
/// ([record init, prepare]) without reading
/// process-global counters that concurrent test classes also move. A bundle is recognized as a contiguous
/// one-transaction entry run inside a batch — never as the whole batch — because the aggregator coalesces a
/// bundle with unrelated same-partition submissions, such as a predecessor's deferred settlement.</para>
/// </summary>
public sealed partial class TestOnePhaseApplyTimeGateCluster : BaseCluster
{
    private const int Partitions = 4;

    private readonly ILogger<IRaft> raftLogger;

    private readonly ILogger<IKahuna> kahunaLogger;

    private readonly ITestOutputHelper output;

    public TestOnePhaseApplyTimeGateCluster(ITestOutputHelper outputHelper)
    {
        output = outputHelper;
        ILoggerFactory loggerFactory = TestLogFactory.Create(outputHelper);
        raftLogger = loggerFactory.CreateLogger<IRaft>();
        kahunaLogger = loggerFactory.CreateLogger<IKahuna>();
    }

    /// <summary>
    /// Per-node executor tap. Counts one-phase bundles and two-phase anchor bundles; while <see cref="Armed"/>,
    /// captures and fails every record-carrying batch; with <see cref="InjectStalledBeforeNext"/> set, replays
    /// every captured batch through the real executor ahead of the next record-carrying batch and applies the
    /// replayed entries to this node's stores exactly as the replication callback would (the raw replay bypasses
    /// the scheduler's completion path, which is the leader's apply owner).
    /// </summary>
    private sealed class BatchTap : IPartitionBatchExecutor
    {
        private readonly IPartitionBatchExecutor inner;
        private readonly List<(int Partition, RaftProposalEntry[] Entries)> stalled = [];
        private volatile bool armed;
        private volatile bool injectBeforeNext;
        private int onePhaseBundles;
        private int twoPhaseAnchorBundles;

        public BatchTap(IPartitionBatchExecutor inner) => this.inner = inner;

        public KahunaManager? Kahuna { get; set; }

        public IRaft? Raft { get; set; }

        public bool Armed { set => armed = value; }

        public bool InjectStalledBeforeNext { set => injectBeforeNext = value; }

        /// <summary>Replays the stalled batches with no expected term, as a node that predates the fence of the append
        /// proposes them. Without it, the log refuses a batch that was built in an earlier term.</summary>
        public bool ReplayWithoutTermFence { get; set; }

        /// <summary>Replayed batches that the log refused.</summary>
        public int RefusedReplays { get; private set; }

        public int StalledBatches { get { lock (stalled) return stalled.Count; } }

        public int OnePhaseBundles => Volatile.Read(ref onePhaseBundles);

        public int TwoPhaseAnchorBundles => Volatile.Read(ref twoPhaseAnchorBundles);

        public void ResetCounts()
        {
            Interlocked.Exchange(ref onePhaseBundles, 0);
            Interlocked.Exchange(ref twoPhaseAnchorBundles, 0);
        }

        public async Task<RaftBatchReplicationResult> ReplicateAsync(int partitionId, IReadOnlyList<RaftProposalEntry> entries, CancellationToken cancellationToken)
        {
            bool carriesRecord = false;
            foreach (RaftProposalEntry entry in entries)
                carriesRecord |= entry.Type == ReplicationTypes.TransactionRecord || entry.Type == ReplicationTypes.OnePhaseBundle;

            CountBundleShapes(BundleEntryTap.ExpandBundles(entries));

            if (armed && carriesRecord)
            {
                lock (stalled)
                    stalled.Add((partitionId, [.. entries]));

                List<RaftEntryResult> failed = new(entries.Count);
                for (int i = 0; i < entries.Count; i++)
                    failed.Add(new RaftEntryResult(RaftOperationStatus.Errored, -1, HLCTimestamp.Zero));

                return new RaftBatchReplicationResult(false, RaftOperationStatus.Errored, HLCTimestamp.Zero, failed);
            }

            if (injectBeforeNext && carriesRecord)
            {
                injectBeforeNext = false;
                await ReplayStalledAsync(cancellationToken);
            }

            return await inner.ReplicateAsync(partitionId, entries, cancellationToken);
        }

        /// <summary>
        /// Counts the commit-protocol bundles inside one batch. The write aggregator legitimately coalesces a
        /// bundle with unrelated same-partition submissions — most often a predecessor's deferred settlement
        /// (a key/value materialization and an intent settle delta) — into one heterogeneous batch, so a bundle
        /// must be recognized as a contiguous entry run tied to one transaction, never as the whole batch. A
        /// submission's entries are contiguous within its batch and are never split across batches, which makes
        /// the runs well defined: a one-phase bundle is [record initialize, prepare, record commit] of one
        /// transaction; a two-phase anchor bundle is [record initialize, prepare] of one transaction with no
        /// same-transaction commit entry directly behind it.
        /// </summary>
        private void CountBundleShapes(IReadOnlyList<RaftProposalEntry> entries)
        {
            int i = 0;
            while (i < entries.Count)
            {
                if (!TryReadSingleRecordCommand(entries[i], out TransactionRecordCommandMessage? init)
                    || init.Kind != TransactionRecordCommandKindMessage.TransactionRecordInitialize
                    || i + 1 >= entries.Count
                    || !IsPrepareOf(entries[i + 1], init))
                {
                    i++;
                    continue;
                }

                if (i + 2 < entries.Count
                    && TryReadSingleRecordCommand(entries[i + 2], out TransactionRecordCommandMessage? decision)
                    && decision.Kind == TransactionRecordCommandKindMessage.TransactionRecordCommit
                    && decision.TransactionIdNode == init.TransactionIdNode
                    && decision.TransactionIdPhysical == init.TransactionIdPhysical
                    && decision.TransactionIdCounter == init.TransactionIdCounter)
                {
                    Interlocked.Increment(ref onePhaseBundles);
                    i += 3;
                }
                else
                {
                    Interlocked.Increment(ref twoPhaseAnchorBundles);
                    i += 2;
                }
            }
        }

        /// <summary>Reads a transaction-record entry that carries exactly one command — the shape of a bundle's
        /// record-initialize and record-commit deltas. A multi-command record delta (a split/merge
        /// reconstruction) is never part of a bundle.</summary>
        private static bool TryReadSingleRecordCommand(RaftProposalEntry entry, [NotNullWhen(true)] out TransactionRecordCommandMessage? command)
        {
            command = null;
            if (entry.Type != ReplicationTypes.TransactionRecord || entry.Data is null)
                return false;

            TransactionRecordDeltaMessage delta = ReplicationSerializer.UnserializeTransactionRecordDeltaMessage(entry.Data);
            if (delta.Commands.Count != 1)
                return false;

            command = delta.Commands[0];
            return true;
        }

        /// <summary>Whether the entry is a prepared-intent delta whose every command prepares a key for the
        /// initialized transaction — a settle delta (resolve/remove) or a foreign transaction's re-prepare that
        /// happens to sit behind an initialize in the same batch is not this bundle's second entry. A multi-key
        /// prepare hoists the shared identity into the delta header and zeroes it on the commands, so the
        /// identity reads from the command with the header as the fallback.</summary>
        private static bool IsPrepareOf(RaftProposalEntry entry, TransactionRecordCommandMessage init)
        {
            if (entry.Type != ReplicationTypes.PreparedIntent || entry.Data is null)
                return false;

            PreparedIntentDeltaMessage delta = ReplicationSerializer.UnserializePreparedIntentDeltaMessage(entry.Data);
            if (delta.Commands.Count == 0)
                return false;

            foreach (PreparedIntentCommandMessage command in delta.Commands)
            {
                if (command.Kind != PreparedIntentCommandKindMessage.PreparedIntentPrepare)
                    return false;

                long node = command.TransactionIdNode;
                long physical = command.TransactionIdPhysical;
                long counter = command.TransactionIdCounter;
                if (node == 0 && physical == 0 && counter == 0 && delta.Header is { } header)
                {
                    node = header.TransactionIdNode;
                    physical = header.TransactionIdPhysical;
                    counter = header.TransactionIdCounter;
                }

                if (node != init.TransactionIdNode || physical != init.TransactionIdPhysical || counter != init.TransactionIdCounter)
                    return false;
            }

            return true;
        }

        private async Task ReplayStalledAsync(CancellationToken ct)
        {
            List<(int Partition, RaftProposalEntry[] Entries)> toReplay;
            lock (stalled)
            {
                toReplay = [.. stalled];
                stalled.Clear();
            }

            foreach ((int partition, RaftProposalEntry[] entries) in toReplay)
            {
                RaftProposalEntry[] replayed = ReplayWithoutTermFence ? [.. entries.Select(static entry => entry with { ExpectedTerm = 0 })] : entries;

                if (!(await inner.ReplicateAsync(partition, replayed, ct)).Success)
                {
                    RefusedReplays++;
                    continue;
                }

                foreach (RaftProposalEntry entry in entries)
                {
                    // The term of the append: the followers get it with the entry, and the commit gate compares it.
                    RaftLog log = new() { LogType = entry.Type, LogData = entry.Data, Term = Raft!.GetPartitionTerm(partition) };
                    if (entry.Type == ReplicationTypes.TransactionRecord)
                        Kahuna!.DurableTransactionRecordStore.Replicate(partition, log);
                    else if (entry.Type == ReplicationTypes.PreparedIntent)
                        Kahuna!.DurablePreparedIntentStore.ApplyDeltaAckPrepares(partition, log);
                    else if (entry.Type == ReplicationTypes.OnePhaseBundle)
                        OnePhaseBundleEntry.Apply(Kahuna!.DurableTransactionRecordStore, Kahuna.DurablePreparedIntentStore, tracker: null, partition, log, entry.Data, replay: false);
                }
            }
        }
    }

    private sealed class Cluster
    {
        public required IRaft[] Rafts;
        public required KahunaManager[] Managers;
        public required BatchTap[] Taps;

        public async Task<int> LeaderIndexOf(int partition, CancellationToken ct)
        {
            while (true)
            {
                for (int i = 0; i < Rafts.Length; i++)
                    if (await Rafts[i].AmILeaderIfHosted(partition, ct))
                        return i;

                await Task.Delay(50, ct);
            }
        }

        public Task Leave() => LeaveCluster(Rafts[0], Rafts[1], Rafts[2]);
    }

    private async Task<Cluster> Assemble(bool applyTimeValidation, Action<Configuration.KahunaConfiguration>? configure = null)
    {
        BatchTap?[] taps = new BatchTap?[3];

        (IRaft raft1, IRaft raft2, IRaft raft3, IKahuna kahuna1, IKahuna kahuna2, IKahuna kahuna3) =
            await AssembleThreNodeCluster("memory", Partitions, raftLogger, kahunaLogger,
                configure: config =>
                {
                    config.OnePhaseApplyTimeValidation = applyTimeValidation;
                    // Short staged-write intent lease so a competitor can slip in behind a stalled proposal
                    // after a small delay — the same lapse a paused or killed coordinator suffers.
                    config.StagedWriteIntentLeaseMs = 200;
                    configure?.Invoke(config);
                },
                decorateWriteBatchExecutor: nodeId => inner => taps[nodeId - 1] = new BatchTap(inner));

        Cluster cluster = new()
        {
            Rafts = [raft1, raft2, raft3],
            Managers = [(KahunaManager)kahuna1, (KahunaManager)kahuna2, (KahunaManager)kahuna3],
            Taps = [taps[0]!, taps[1]!, taps[2]!]
        };

        for (int i = 0; i < 3; i++)
        {
            cluster.Taps[i].Kahuna = cluster.Managers[i];
            cluster.Taps[i].Raft = cluster.Rafts[i];
        }

        return cluster;
    }

    private static int PartitionOf(KahunaManager manager, string key) => manager.KeyValues.LocateDurablePartition(key).PartitionId;

    /// <summary>A fresh key routed to (or, with <paramref name="on"/> false, away from) <paramref name="partition"/>.
    /// Hash routing hashes the key space (the prefix before the last '/'), so the candidates vary the key
    /// space itself: <c>{prefix}{i}/{random}</c>.</summary>
    private static string KeyRoutedTo(KahunaManager manager, string prefix, int partition, bool on = true)
    {
        string random = Guid.NewGuid().ToString("N")[..8];
        for (int i = 0; i < 4_096; i++)
        {
            string candidate = $"{prefix}{i}/{random}";
            if ((PartitionOf(manager, candidate) == partition) == on)
                return candidate;
        }

        throw new InvalidOperationException($"no key space under {prefix} routes {(on ? "to" : "away from")} partition {partition}");
    }

    private static async Task SeedDurable(Cluster cluster, string key, string value)
    {
        KeyValueTransactionResult seeded = await RetryOnMustRetry(
            cluster.Managers[0], Encoding.UTF8.GetBytes($"BEGIN SET `{key}` '{value}' COMMIT END"), null, null);
        Assert.Equal(KeyValueResponseType.Set, seeded.Type);

        int partition = PartitionOf(cluster.Managers[0], key);
        foreach (KahunaManager manager in cluster.Managers)
            await WaitUntilAsync(() => manager.DurablePreparedIntentStore.TryGetLedgerHead(partition, key, out _, out _, out _));
    }

    private static async Task<long> LedgerHeadRevision(KahunaManager manager, int partition, string key)
    {
        long revision = -1;
        await WaitUntilAsync(() => manager.DurablePreparedIntentStore.TryGetLedgerHead(partition, key, out revision, out _, out _));
        return revision;
    }

    private static async Task<(TransactionHandle Handle, long BaseRevision)> StartAndRead(
        KahunaManager coordinator, string coordinatorKey, string readKey, CancellationToken ct)
    {
        (KeyValueResponseType startType, TransactionHandle handle) = await coordinator.LocateAndStartTransaction(
            new KeyValueTransactionOptions
            {
                CoordinatorKey = coordinatorKey,
                Locking = KeyValueTransactionLocking.Optimistic,
                ReadValidation = ReadValidation.TrackAndValidate,
                AsyncRelease = true,
                Timeout = 60_000
            }, ct);
        Assert.Equal(KeyValueResponseType.Set, startType);

        (KeyValueResponseType readType, ReadOnlyKeyValueEntry? entry) = await coordinator.LocateAndTryGetValue(
            handle.TransactionId, readKey, -1, HLCTimestamp.Zero, KeyValueDurability.Persistent, ct,
            coordinatorKey: handle.CoordinatorKey, operationId: TransactionOperationId.NewRandom());
        Assert.Equal(KeyValueResponseType.Get, readType);

        return (handle, entry?.Revision ?? -1);
    }

    private static async Task Write(KahunaManager coordinator, TransactionHandle handle, string key, string value, CancellationToken ct)
    {
        (KeyValueResponseType writeType, _, _) = await coordinator.LocateAndTrySetKeyValue(
            handle.TransactionId, key, Encoding.UTF8.GetBytes(value), null, -1, KeyValueFlags.None, 0,
            KeyValueDurability.Persistent, ct,
            coordinatorKey: handle.CoordinatorKey, operationId: TransactionOperationId.NewRandom());
        Assert.Equal(KeyValueResponseType.Set, writeType);
    }

    /// <summary>Drives a retryable commit to its terminal answer, letting recovery settle stalled intents.</summary>
    private static async Task<KeyValueResponseType> CommitToTerminal(KahunaManager coordinator, TransactionHandle handle, CancellationToken ct)
    {
        (KeyValueResponseType type, _) = await coordinator.LocateAndCommitTransaction(handle, ct);
        for (int attempt = 0; attempt < 50 && type == KeyValueResponseType.MustRetry; attempt++)
        {
            await Task.Delay(200, ct);
            await coordinator.KeyValues.RecoverPreparedIntents(ct);
            (type, _) = await coordinator.LocateAndCommitTransaction(handle, ct);
        }

        return type;
    }

    private static async Task<string> ReadValue(KahunaManager manager, string key, CancellationToken ct)
    {
        (KeyValueResponseType type, ReadOnlyKeyValueEntry? entry) = await manager.LocateAndTryGetValue(
            HLCTimestamp.Zero, key, -1, HLCTimestamp.Zero, KeyValueDurability.Persistent, ct);
        Assert.Equal(KeyValueResponseType.Get, type);
        return Encoding.UTF8.GetString(entry!.Value!);
    }

    private static async Task AssertRecordOnEveryReplica(Cluster cluster, TransactionHandle handle, TransactionDecision decision, int rejectedBundles)
    {
        foreach (KahunaManager manager in cluster.Managers)
        {
            await WaitUntilAsync(() =>
                manager.DurableTransactionRecordStore.Get(handle.TransactionId, 1) is { } record
                && record.Decision == decision
                && (record.RejectedBundledCommitOpIds?.Count ?? 0) >= rejectedBundles);
        }
    }

    /// <summary>Every replica applied the stalled bundle and memoed its rejection, and none recorded Commit. The
    /// record may already be Abort: a replica whose advisory fence flagged the same stale base drives a
    /// best-effort abort at the anchor the moment the prepare applies, racing this observation.</summary>
    private static async Task AssertBundleRejectedOnEveryReplica(Cluster cluster, TransactionHandle handle)
    {
        foreach (KahunaManager manager in cluster.Managers)
        {
            await WaitUntilAsync(() =>
                manager.DurableTransactionRecordStore.Get(handle.TransactionId, 1) is { } record
                && (record.RejectedBundledCommitOpIds?.Count ?? 0) >= 1);

            Assert.NotEqual(TransactionDecision.Commit, manager.DurableTransactionRecordStore.Get(handle.TransactionId, 1)!.Decision);
        }
    }

    // ── bundle recognition inside coalesced batches ───────────────────────────────

    /// <summary>Executor stub for driving the tap's counting directly: reports every entry committed.</summary>
    private sealed class SucceedingExecutor : IPartitionBatchExecutor
    {
        public Task<RaftBatchReplicationResult> ReplicateAsync(int partitionId, IReadOnlyList<RaftProposalEntry> entries, CancellationToken cancellationToken)
        {
            List<RaftEntryResult> results = new(entries.Count);
            for (int i = 0; i < entries.Count; i++)
                results.Add(new RaftEntryResult(RaftOperationStatus.Success, i + 1, HLCTimestamp.Zero));

            return Task.FromResult(new RaftBatchReplicationResult(true, RaftOperationStatus.Success, HLCTimestamp.Zero, results));
        }
    }

    private static RaftProposalEntry RecordInit(HLCTimestamp txId) => new(
        ReplicationTypes.TransactionRecord,
        TransactionRecordStore.SerializeDelta([new InitializeTransactionCommand(
            txId, 1, "coord", "coord", new HLCTimestamp(0, txId.L + 1, 0), new HLCTimestamp(0, txId.L + 60_000, 0),
            ManifestHash: 42, Participants: [], OpId: HLCTimestamp.Zero, CreatedAt: txId)]),
        AutoCommit: true, ExpectedGeneration: 0);

    private static RaftProposalEntry RecordCommit(HLCTimestamp txId) => new(
        ReplicationTypes.TransactionRecord,
        TransactionRecordStore.SerializeDelta([new CommitTransactionCommand(
            txId, 1, ManifestHash: 42, OpId: HLCTimestamp.Zero, AttemptHlc: new HLCTimestamp(0, txId.L + 2, 0))]),
        AutoCommit: true, ExpectedGeneration: 0);

    private static PreparedIntent IntentOf(HLCTimestamp txId, string key) => new(
        txId, 1, key, ManifestHash: 42, RecordAnchorKey: key, CommitTimestamp: new HLCTimestamp(0, txId.L + 1, 0),
        State: KeyValueState.Set, Value: "1"u8.ToArray(), Bucket: null, Revision: 1, Expires: HLCTimestamp.Zero,
        NoRevision: false, BaseRevision: PreparedIntent.UnknownBaseRevision, BaseState: KeyValueState.Undefined,
        RecoveryDeadline: HLCTimestamp.Zero, Resolution: PreparedIntentResolution.Pending);

    private static RaftProposalEntry Prepare(HLCTimestamp txId, params string[] keys) => new(
        ReplicationTypes.PreparedIntent,
        PreparedIntentStore.SerializeDelta([.. keys.Select(key => new PrepareIntentCommand(IntentOf(txId, key)))]),
        AutoCommit: true, ExpectedGeneration: 0);

    private static RaftProposalEntry Settle(HLCTimestamp txId, string key) => new(
        ReplicationTypes.PreparedIntent,
        PreparedIntentStore.SerializeDelta([
            new ResolveIntentCommand(txId, 1, key, Commit: true),
            new RemoveIntentCommand(txId, 1, key)]),
        AutoCommit: true, ExpectedGeneration: 0);

    private static RaftProposalEntry Materialization() => new(
        ReplicationTypes.KeyValues, [], AutoCommit: true, ExpectedGeneration: 0);

    private static async Task<(int OnePhase, int TwoPhase)> CountsOf(params RaftProposalEntry[] entries)
    {
        BatchTap tap = new(new SucceedingExecutor());
        await tap.ReplicateAsync(1, entries, CancellationToken.None);
        return (tap.OnePhaseBundles, tap.TwoPhaseAnchorBundles);
    }

    /// <summary>
    /// The aggregator coalesces a bundle with unrelated same-partition submissions into one heterogeneous
    /// batch — most often a predecessor's deferred settlement (its intent settle delta and its key/value
    /// materialization). The tap must recognize the bundle inside such a batch, and must not mistake a
    /// neighboring entry of another transaction for a part of the bundle.
    /// </summary>
    [Fact]
    public async Task BundleCounting_RecognizesBundles_InsideCoalescedBatches()
    {
        HLCTimestamp predecessor = new(0, 100, 0);
        HLCTimestamp txId = new(0, 200, 0);
        HLCTimestamp other = new(0, 300, 0);

        // A bundle riding alone in its batch still counts.
        Assert.Equal((0, 1), await CountsOf(RecordInit(txId), Prepare(txId, "k")));
        Assert.Equal((1, 0), await CountsOf(RecordInit(txId), Prepare(txId, "k"), RecordCommit(txId)));

        // A predecessor's settlement coalesced around the bundle must not hide it.
        Assert.Equal((0, 1), await CountsOf(Settle(predecessor, "p"), RecordInit(txId), Prepare(txId, "k"), Materialization()));
        Assert.Equal((1, 0), await CountsOf(Settle(predecessor, "p"), RecordInit(txId), Prepare(txId, "k"), RecordCommit(txId), Materialization()));

        // A multi-key prepare hoists the transaction identity into the delta header; the bundle still counts.
        Assert.Equal((1, 0), await CountsOf(RecordInit(txId), Prepare(txId, "k1", "k2"), RecordCommit(txId)));

        // Another transaction's commit entry directly behind an anchor bundle does not turn it one-phase.
        Assert.Equal((0, 1), await CountsOf(RecordInit(txId), Prepare(txId, "k"), RecordCommit(other)));

        // A neighbor that is not this transaction's prepare never completes a bundle.
        Assert.Equal((0, 0), await CountsOf(RecordInit(txId), Settle(predecessor, "p")));
        Assert.Equal((0, 0), await CountsOf(RecordInit(txId), Prepare(other, "k")));
        Assert.Equal((0, 0), await CountsOf(Settle(predecessor, "p"), Materialization()));

        // One bundle entry that carries the three parts counts as one one-phase bundle, also beside a settlement.
        Assert.Equal((1, 0), await CountsOf(BundleEntry(txId, "k")));
        Assert.Equal((1, 0), await CountsOf(Settle(predecessor, "p"), BundleEntry(txId, "k1", "k2"), Materialization()));
    }

    private static RaftProposalEntry BundleEntry(HLCTimestamp txId, params string[] keys) => new(
        ReplicationTypes.OnePhaseBundle,
        OnePhaseBundleEntry.Serialize(RecordInit(txId).Data, Prepare(txId, keys).Data, RecordCommit(txId).Data),
        AutoCommit: true, ExpectedGeneration: 0);

    // ── ledger size bound ─────────────────────────────────────────────────────────

    /// <summary>
    /// A load of new keys that passes the head budget of a partition's ledger slice moves the slice's horizon
    /// on every replica to the same floor and leaves the same heads. A transaction that read before the load
    /// is then refused at its commit and its write is not applied; with the bound off the same transaction
    /// commits, so the refusal is the bound's.
    /// </summary>
    [Theory]
    [InlineData(20)]
    [InlineData(0)]
    public async Task LoadOverTheLedgerBudget_MovesTheHorizonOnEveryReplica_AndRefusesTheOlderTransaction(int maxEntries)
    {
        CancellationToken ct = TestContext.Current.CancellationToken;
        Cluster cluster = await Assemble(applyTimeValidation: true, config =>
        {
            config.CommittedHeadLedgerMaxEntries = maxEntries;
            // The older transaction stays idle for the whole load; its staged write must not lapse meanwhile.
            config.StagedWriteIntentLeaseMs = 120_000;
        });

        try
        {
            await RunUnderStableLeadership(cluster.Rafts[0], Partitions, async () =>
            {
                // One key space, so every key of the load routes to one partition.
                string space = "atv-bound-" + Guid.NewGuid().ToString("N")[..8];
                string victim = $"{space}/victim";
                await SeedDurable(cluster, victim, "100");
                int partition = PartitionOf(cluster.Managers[0], victim);
                int leader = await cluster.LeaderIndexOf(partition, ct);
                KahunaManager coordinator = cluster.Managers[leader];

                // The older transaction: it validates the victim's base before the load starts.
                (TransactionHandle older, _) = await StartAndRead(coordinator, KeyRoutedTo(coordinator, "atv-coord", partition), victim, ct);
                await Write(coordinator, older, victim, "150", ct);

                const int loadKeys = 30;
                for (int i = 0; i < loadKeys; i++)
                    await SeedDurable(cluster, $"{space}/k{i:D2}", "v");

                // The horizon may not come nearer than the minimum, so the load stays in the slice until the
                // newest commit is that far ahead of it.
                await Task.Delay(PreparedIntentStore.LedgerSizeBoundMinRetentionMs + 2_000, ct);
                await SeedDurable(cluster, $"{space}/trigger", "v");

                if (maxEntries == 0)
                {
                    foreach (KahunaManager manager in cluster.Managers)
                    {
                        Assert.Equal(0, manager.DurablePreparedIntentStore.GetLedgerSizeFloor(partition));
                        Assert.Equal(loadKeys + 2, manager.DurablePreparedIntentStore.CommittedHeadCountForPartition(partition));
                    }

                    Assert.Equal(KeyValueResponseType.Committed, await CommitToTerminal(coordinator, older, ct));
                    Assert.Equal("150", await ReadValue(cluster.Managers[(leader + 1) % 3], victim, ct));
                    return;
                }

                // Every replica raised the floor at the same entry: same floor, same heads, inside the budget.
                PreparedIntentStore reference = cluster.Managers[0].DurablePreparedIntentStore;
                await WaitUntilAsync(() => reference.GetLedgerSizeFloor(partition) > 0);
                long floor = reference.GetLedgerSizeFloor(partition);

                foreach (KahunaManager manager in cluster.Managers)
                {
                    PreparedIntentStore store = manager.DurablePreparedIntentStore;
                    await WaitUntilAsync(() => store.GetLedgerSizeFloor(partition) == floor);
                    Assert.Equal(reference.SnapshotLedger(partition), store.SnapshotLedger(partition));
                    Assert.True(store.CommittedHeadCountForPartition(partition) <= maxEntries);
                    Assert.False(store.TryGetLedgerHead(partition, $"{space}/k00", out _, out _, out _));
                    Assert.True(store.TryGetLedgerHead(partition, $"{space}/trigger", out _, out _, out _));
                }

                // The older transaction began before the floor: its base cannot be verified, so it does not commit.
                Assert.NotEqual(KeyValueResponseType.Committed, await CommitToTerminal(coordinator, older, ct));

                // A transaction that begins now commits, on a base nobody else wrote.
                (TransactionHandle younger, long baseRevision) = await StartAndRead(coordinator, KeyRoutedTo(coordinator, "atv-coord", partition), victim, ct);
                await Write(coordinator, younger, victim, "200", ct);
                Assert.Equal(KeyValueResponseType.Committed, await CommitToTerminal(coordinator, younger, ct));

                foreach (KahunaManager manager in cluster.Managers)
                    await WaitUntilAsync(() =>
                        manager.DurablePreparedIntentStore.TryGetLedgerHead(partition, victim, out long head, out _, out _) && head == baseRevision + 1);

                Assert.Equal("200", await ReadValue(cluster.Managers[(leader + 1) % 3], victim, ct));
            });
        }
        finally
        {
            await cluster.Leave();
        }
    }

    // ── eligibility ───────────────────────────────────────────────────────────────

    [Fact]
    public async Task ReadModifyWrite_WithApplyTimeValidation_CommitsOnePhase_OnEveryReplica()
    {
        CancellationToken ct = TestContext.Current.CancellationToken;
        Cluster cluster = await Assemble(applyTimeValidation: true);

        try
        {
            await RunUnderStableLeadership(cluster.Rafts[0], Partitions, async () =>
            {
                string key = "atv-rmw/" + Guid.NewGuid().ToString("N")[..8];
                await SeedDurable(cluster, key, "100");
                int partition = PartitionOf(cluster.Managers[0], key);
                int leader = await cluster.LeaderIndexOf(partition, ct);
                KahunaManager coordinator = cluster.Managers[leader];
                cluster.Taps[leader].ResetCounts();

                (TransactionHandle handle, long baseRevision) = await StartAndRead(coordinator, KeyRoutedTo(coordinator, "atv-coord", partition), key, ct);
                await Write(coordinator, handle, key, "150", ct);

                (KeyValueResponseType commitType, _) = await coordinator.LocateAndCommitTransaction(handle, ct);
                Assert.Equal(KeyValueResponseType.Committed, commitType);

                Assert.True(cluster.Taps[leader].OnePhaseBundles >= 1, "a read-modify-write must take the one-phase bundle with apply-time validation on");
                Assert.Equal(0, cluster.Taps[leader].TwoPhaseAnchorBundles);

                await AssertRecordOnEveryReplica(cluster, handle, TransactionDecision.Commit, rejectedBundles: 0);

                // Settlement is deferred: every replica's ledger reaches the committed revision once it applies.
                foreach (KahunaManager manager in cluster.Managers)
                    await WaitUntilAsync(() =>
                        manager.DurablePreparedIntentStore.TryGetLedgerHead(partition, key, out long head, out _, out _) && head == baseRevision + 1);

                Assert.Equal("150", await ReadValue(cluster.Managers[1], key, ct));
            });
        }
        finally
        {
            await cluster.Leave();
        }
    }

    /// <summary>A coordinator key routed to a partition whose leader is <paramref name="nodeIndex"/>, so the
    /// transaction's session — and its finalize — runs on that node.</summary>
    private static async Task<string> KeyLedBy(Cluster cluster, string prefix, int nodeIndex, CancellationToken ct)
    {
        string random = Guid.NewGuid().ToString("N")[..8];
        for (int i = 0; i < 4_096; i++)
        {
            string candidate = $"{prefix}{i}/{random}";
            if (await cluster.LeaderIndexOf(PartitionOf(cluster.Managers[0], candidate), ct) == nodeIndex)
                return candidate;
        }

        throw new InvalidOperationException($"no key space under {prefix} routes to a partition led by node {nodeIndex}");
    }

    /// <summary>
    /// The session node does not lead the anchor partition: the one-phase bundle crosses the wire whole as one
    /// typed forward, the receiving leader proposes [record init, prepare, decision] as one atomic batch, and the
    /// canonical Commit comes back in the reply — no two-phase fallback, no separate decision call, no record
    /// lookup, and the committed value is readable from the session node when the commit returns.
    /// </summary>
    [Fact]
    public async Task ReadModifyWrite_RemoteAnchorLeader_CommitsThroughTheForwardedOnePhaseBundle()
    {
        CancellationToken ct = TestContext.Current.CancellationToken;
        Cluster cluster = await Assemble(applyTimeValidation: true);

        try
        {
            await RunUnderStableLeadership(cluster.Rafts[0], Partitions, async () =>
            {
                string key = "atv-remote/" + Guid.NewGuid().ToString("N")[..8];
                await SeedDurable(cluster, key, "100");
                int partition = PartitionOf(cluster.Managers[0], key);
                int leader = await cluster.LeaderIndexOf(partition, ct);

                // The session lives on a node that does not lead the written key's partition.
                int sessionIndex = (leader + 1) % 3;
                KahunaManager session = cluster.Managers[sessionIndex];
                Assert.False(await cluster.Rafts[sessionIndex].AmILeaderIfHosted(partition, ct));
                string coordinatorKey = await KeyLedBy(cluster, "atv-remote-coord", sessionIndex, ct);

                cluster.Taps[leader].ResetCounts();
                DurableTransportCounts before = session.KeyValues.DurableTransportCounts;

                (TransactionHandle handle, long baseRevision) = await StartAndRead(session, coordinatorKey, key, ct);
                await Write(session, handle, key, "150", ct);

                (KeyValueResponseType commitType, _) = await session.LocateAndCommitTransaction(handle, ct);
                Assert.Equal(KeyValueResponseType.Committed, commitType);

                DurableTransportCounts after = session.KeyValues.DurableTransportCounts;

                // One typed one-phase forward replaced the bundle forward and the decision forward; the
                // canonical outcome came back with it, so no record lookup was needed.
                Assert.Equal(1, after.OnePhaseForwards - before.OnePhaseForwards);
                Assert.Equal(0, after.BundleForwards - before.BundleForwards);
                Assert.Equal(0, after.DecisionForwards - before.DecisionForwards);
                Assert.Equal(0, after.RecordLookupForwards - before.RecordLookupForwards);

                // The receiving leader proposed the forwarded entries as one one-phase bundle.
                Assert.True(cluster.Taps[leader].OnePhaseBundles >= 1, "the forwarded one-phase bundle must be proposed as one atomic batch on the anchor leader");
                Assert.Equal(0, cluster.Taps[leader].TwoPhaseAnchorBundles);

                await AssertRecordOnEveryReplica(cluster, handle, TransactionDecision.Commit, rejectedBundles: 0);

                foreach (KahunaManager manager in cluster.Managers)
                    await WaitUntilAsync(() =>
                        manager.DurablePreparedIntentStore.TryGetLedgerHead(partition, key, out long head, out _, out _) && head == baseRevision + 1);

                Assert.Equal("150", await ReadValue(session, key, ct));
            });
        }
        finally
        {
            await cluster.Leave();
        }
    }

    [Fact]
    public async Task ReadModifyWrite_WithoutTheOption_TakesTwoPhase()
    {
        CancellationToken ct = TestContext.Current.CancellationToken;
        Cluster cluster = await Assemble(applyTimeValidation: false);

        try
        {
            await RunUnderStableLeadership(cluster.Rafts[0], Partitions, async () =>
            {
                string key = "atv-off/" + Guid.NewGuid().ToString("N")[..8];
                await SeedDurable(cluster, key, "100");
                int partition = PartitionOf(cluster.Managers[0], key);
                int leader = await cluster.LeaderIndexOf(partition, ct);
                KahunaManager coordinator = cluster.Managers[leader];
                cluster.Taps[leader].ResetCounts();

                (TransactionHandle handle, _) = await StartAndRead(coordinator, KeyRoutedTo(coordinator, "atv-coord", partition), key, ct);
                await Write(coordinator, handle, key, "150", ct);

                (KeyValueResponseType commitType, _) = await coordinator.LocateAndCommitTransaction(handle, ct);
                Assert.Equal(KeyValueResponseType.Committed, commitType);

                Assert.Equal(0, cluster.Taps[leader].OnePhaseBundles);
                Assert.True(cluster.Taps[leader].TwoPhaseAnchorBundles >= 1, "without the option a read-modify-write in a multi-process group runs two-phase");
                Assert.Equal("150", await ReadValue(cluster.Managers[0], key, ct));
            });
        }
        finally
        {
            await cluster.Leave();
        }
    }

    [Fact]
    public async Task OffPartitionRead_KeepsTheBundleClosed_OnPartitionRead_AndRangeLock_Open()
    {
        CancellationToken ct = TestContext.Current.CancellationToken;
        Cluster cluster = await Assemble(applyTimeValidation: true);

        try
        {
            await RunUnderStableLeadership(cluster.Rafts[0], Partitions, async () =>
            {
                string key = "atv-elig/" + Guid.NewGuid().ToString("N")[..8];
                await SeedDurable(cluster, key, "100");
                int partition = PartitionOf(cluster.Managers[0], key);
                int leader = await cluster.LeaderIndexOf(partition, ct);
                KahunaManager coordinator = cluster.Managers[leader];
                string coordinatorKey = KeyRoutedTo(coordinator, "atv-coord", partition);

                // A read-only key routed to another partition: no deterministic apply-time check exists for
                // it, so the bundle stays closed.
                string offPartitionRead = KeyRoutedTo(coordinator, "atv-read", partition, on: false);
                await SeedDurable(cluster, offPartitionRead, "1");
                cluster.Taps[leader].ResetCounts();
                (TransactionHandle offHandle, _) = await StartAndRead(coordinator, coordinatorKey, offPartitionRead, ct);
                await Write(coordinator, offHandle, key, "101", ct);
                Assert.Equal(KeyValueResponseType.Committed, (await coordinator.LocateAndCommitTransaction(offHandle, ct)).Type);
                Assert.Equal(0, cluster.Taps[leader].OnePhaseBundles);
                Assert.True(cluster.Taps[leader].TwoPhaseAnchorBundles >= 1);

                // A range lock on the anchor partition: the bundle is fenced to the term the lock was granted in. Open.
                cluster.Taps[leader].ResetCounts();
                (TransactionHandle rangeHandle, _) = await StartAndRead(coordinator, coordinatorKey, key, ct);
                (KeyValueResponseType lockType, _) = await coordinator.LocateAndTryAcquireRangeLock(
                    rangeHandle.TransactionId, "atv-elig", key, true, key + "~", false, 60_000,
                    KeyValueDurability.Persistent, RangeLockMode.Shared, ct,
                    coordinatorKey: rangeHandle.CoordinatorKey, operationId: TransactionOperationId.NewRandom());
                Assert.Equal(KeyValueResponseType.Locked, lockType);
                await Write(coordinator, rangeHandle, key, "102", ct);
                Assert.Equal(KeyValueResponseType.Committed, (await coordinator.LocateAndCommitTransaction(rangeHandle, ct)).Type);
                Assert.Equal(1, cluster.Taps[leader].OnePhaseBundles);
                Assert.Equal(0, cluster.Taps[leader].TwoPhaseAnchorBundles);

                // A read-only key on the anchor partition rides into the bundle as a checked dependency: open.
                string onPartitionRead = KeyRoutedTo(coordinator, "atv-read", partition);
                await SeedDurable(cluster, onPartitionRead, "1");
                cluster.Taps[leader].ResetCounts();
                (TransactionHandle onHandle, _) = await StartAndRead(coordinator, coordinatorKey, onPartitionRead, ct);
                await Write(coordinator, onHandle, key, "103", ct);
                Assert.Equal(KeyValueResponseType.Committed, (await coordinator.LocateAndCommitTransaction(onHandle, ct)).Type);
                Assert.True(cluster.Taps[leader].OnePhaseBundles >= 1, "an on-partition point read must keep the bundle open");

                Assert.Equal("103", await ReadValue(cluster.Managers[0], key, ct));
            });
        }
        finally
        {
            await cluster.Leave();
        }
    }

    /// <summary>
    /// The accounts shape: a primary-key update reads the index entry (read-only), then reads and writes the
    /// row. Whether the bundle opens is decided by where the index key space was placed relative to the row key
    /// space — an independent hash draw when the spaces are named apart, so the same workload took one phase on
    /// some clusters and two on others. An index space named in the row space's placement group is on the anchor
    /// partition on every cluster, and the bundle opens; an index space named apart, when it draws another
    /// partition, is reported for what it is (<c>off_partition_read</c>), never as a flag that did not take effect.
    /// </summary>
    [Fact]
    public async Task IndexReadInTheRowGroup_EntersTheBundle_AndEveryExclusionIsNamed()
    {
        CancellationToken ct = TestContext.Current.CancellationToken;
        Cluster cluster = await Assemble(applyTimeValidation: true);

        try
        {
            await RunUnderStableLeadership(cluster.Rafts[0], Partitions, async () =>
            {
                string table = "atv-tbl" + Guid.NewGuid().ToString("N")[..8];
                string id = Guid.NewGuid().ToString("N")[..8];
                string row = $"{table}:r/{id}";
                string groupedIndex = $"{table}:r|i:pk/{id}";
                int partition = PartitionOf(cluster.Managers[0], row);
                Assert.Equal(partition, PartitionOf(cluster.Managers[0], groupedIndex));

                // The same index named apart from its rows: pick a table id whose index space draws another partition.
                string apartIndex = $"{table}:i:pk/{id}";
                for (int i = 0; PartitionOf(cluster.Managers[0], apartIndex) == partition; i++)
                    apartIndex = $"{table}{i}:i:pk/{id}";

                await SeedDurable(cluster, row, "100");
                await SeedDurable(cluster, groupedIndex, id);
                await SeedDurable(cluster, apartIndex, id);

                int leader = await cluster.LeaderIndexOf(partition, ct);
                KahunaManager coordinator = cluster.Managers[leader];
                string coordinatorKey = KeyRoutedTo(coordinator, "atv-coord", partition);

                using MetricCapture gate = new("outcome", "kahuna.durable_tx.one_phase_gate");

                // Index lookup in the row group, then read-modify-write of the row: one partition, one barrier.
                cluster.Taps[leader].ResetCounts();
                (TransactionHandle grouped, _) = await StartAndRead(coordinator, coordinatorKey, groupedIndex, ct);
                await ReadInTransaction(coordinator, grouped, row, ct);
                await Write(coordinator, grouped, row, "101", ct);
                Assert.Equal(KeyValueResponseType.Committed, (await coordinator.LocateAndCommitTransaction(grouped, ct)).Type);
                Assert.True(cluster.Taps[leader].OnePhaseBundles >= 1, "an index read placed with its rows must keep the bundle open");
                Assert.True(gate.Total("kahuna.durable_tx.one_phase_gate", "entered") >= 1);

                // The same lookup through an index placed apart: two phases, and the verdict says why.
                double offPartitionBefore = gate.Total("kahuna.durable_tx.one_phase_gate", "off_partition_read");
                cluster.Taps[leader].ResetCounts();
                (TransactionHandle apart, _) = await StartAndRead(coordinator, coordinatorKey, apartIndex, ct);
                await ReadInTransaction(coordinator, apart, row, ct);
                await Write(coordinator, apart, row, "102", ct);
                Assert.Equal(KeyValueResponseType.Committed, (await coordinator.LocateAndCommitTransaction(apart, ct)).Type);
                Assert.Equal(0, cluster.Taps[leader].OnePhaseBundles);
                Assert.True(cluster.Taps[leader].TwoPhaseAnchorBundles >= 1);
                Assert.True(gate.Total("kahuna.durable_tx.one_phase_gate", "off_partition_read") > offPartitionBefore);
                Assert.Equal(0, gate.Total("kahuna.durable_tx.one_phase_gate", "read_set_beyond_writes"));

                // A range lock over the rows of the anchor partition keeps the bundle open.
                double enteredBefore = gate.Total("kahuna.durable_tx.one_phase_gate", "entered");
                cluster.Taps[leader].ResetCounts();
                (TransactionHandle ranged, _) = await StartAndRead(coordinator, coordinatorKey, row, ct);
                (KeyValueResponseType lockType, _) = await coordinator.LocateAndTryAcquireRangeLock(
                    ranged.TransactionId, $"{table}:r", row, true, row + "~", false, 60_000,
                    KeyValueDurability.Persistent, RangeLockMode.Shared, ct,
                    coordinatorKey: ranged.CoordinatorKey, operationId: TransactionOperationId.NewRandom());
                Assert.Equal(KeyValueResponseType.Locked, lockType);
                await Write(coordinator, ranged, row, "103", ct);
                Assert.Equal(KeyValueResponseType.Committed, (await coordinator.LocateAndCommitTransaction(ranged, ct)).Type);
                Assert.Equal(1, cluster.Taps[leader].OnePhaseBundles);
                Assert.True(gate.Total("kahuna.durable_tx.one_phase_gate", "entered") > enteredBefore);

                Assert.Equal("103", await ReadValue(cluster.Managers[0], row, ct));
            });
        }
        finally
        {
            await cluster.Leave();
        }
    }

    /// <summary>A further point read inside an open transaction (a validated base once the key is written).</summary>
    private static async Task ReadInTransaction(KahunaManager coordinator, TransactionHandle handle, string key, CancellationToken ct)
    {
        (KeyValueResponseType readType, _) = await coordinator.LocateAndTryGetValue(
            handle.TransactionId, key, -1, HLCTimestamp.Zero, KeyValueDurability.Persistent, ct,
            coordinatorKey: handle.CoordinatorKey, operationId: TransactionOperationId.NewRandom());
        Assert.Equal(KeyValueResponseType.Get, readType);
    }

    // ── the stall interleavings ───────────────────────────────────────────────────

    /// <summary>Stalls the coordinator's next record-carrying proposal and returns the tap that holds it.</summary>
    private static async Task<BatchTap> StallCommit(Cluster cluster, KahunaManager coordinator, TransactionHandle handle, CancellationToken ct)
    {
        foreach (BatchTap tap in cluster.Taps)
            tap.Armed = true;

        (KeyValueResponseType commitType, _) = await coordinator.LocateAndCommitTransaction(handle, ct);
        Assert.Equal(KeyValueResponseType.MustRetry, commitType);

        foreach (BatchTap tap in cluster.Taps)
            tap.Armed = false;

        BatchTap holder = cluster.Taps.Single(static t => t.StalledBatches > 0);

        // Twice the configured lease: the stalled transaction's in-memory write intent was claimed for the commit
        // by the probe that preceded the stalled proposal, so it outlives the lease and keeps excluding writers.
        await Task.Delay(400, ct);
        return holder;
    }

    /// <summary>Replays the stalled batches ahead of a throwaway durable commit on the same partition (the heal:
    /// the stalled entry surfaces in log order ahead of the next proposal).</summary>
    private static async Task Heal(Cluster cluster, BatchTap holder, KahunaManager coordinator, int partition)
    {
        holder.InjectStalledBeforeNext = true;
        string trigger = KeyRoutedTo(coordinator, "atv-trigger", partition);
        KeyValueTransactionResult triggered = await RetryOnMustRetry(
            coordinator, Encoding.UTF8.GetBytes($"BEGIN SET `{trigger}` '1' COMMIT END"), null, null);
        Assert.Equal(KeyValueResponseType.Set, triggered.Type);
        Assert.Equal(0, holder.StalledBatches);
    }

    /// <summary>
    /// The lost-update shape of a stalled bundle: the same base commits and fully settles while the
    /// read-modify-write's bundle is in flight, and the bundle applies afterwards. A competitor cannot do that
    /// through the write path any more — the victim's staged intent is claimed for its commit and excludes it
    /// for as long as the bundle is in flight — so the base is moved on every replica's ledger directly, the
    /// shape a path that never meets the intent would leave. The apply-time base check rejects the bundle on
    /// every replica — the record stays Undecided, memoed — and the retry is told the truth: a conflict abort.
    /// </summary>
    [Fact]
    public async Task StalledBundle_CompetitorCommittedTheBase_IsRejectedOnEveryReplica_AndAbortsTruthfully()
    {
        CancellationToken ct = TestContext.Current.CancellationToken;
        Cluster cluster = await Assemble(applyTimeValidation: true);

        try
        {
            await RunUnderStableLeadership(cluster.Rafts[0], Partitions, async () =>
            {
                string key = "atv-lost/" + Guid.NewGuid().ToString("N")[..8];
                await SeedDurable(cluster, key, "100");
                int partition = PartitionOf(cluster.Managers[0], key);
                int leader = await cluster.LeaderIndexOf(partition, ct);
                KahunaManager coordinator = cluster.Managers[leader];

                (TransactionHandle victim, long baseRevision) = await StartAndRead(coordinator, KeyRoutedTo(coordinator, "atv-coord", partition), key, ct);
                await Write(coordinator, victim, key, "99", ct);

                BatchTap holder = await StallCommit(cluster, coordinator, victim, ct);

                // A competitor that meets the victim's staged intent is excluded while the bundle is in flight,
                // even though the intent's lease has run out.
                (KeyValueResponseType excluded, _, _) = await coordinator.LocateAndTrySetKeyValue(
                    HLCTimestamp.Zero, key, "101"u8.ToArray(), null, -1, KeyValueFlags.None, 0, KeyValueDurability.Persistent, ct);
                Assert.Equal(KeyValueResponseType.MustRetry, excluded);

                // The same base, committed and settled on every replica's ledger behind the intent's back.
                HLCTimestamp competitorTx = new(0, victim.TransactionId.L + 1, 0);
                PreparedIntent competitor = new(
                    competitorTx, 1, key, ManifestHash: 7, RecordAnchorKey: key, CommitTimestamp: new HLCTimestamp(0, competitorTx.L + 1, 0),
                    State: KeyValueState.Set, Value: "101"u8.ToArray(), Bucket: null, Revision: baseRevision + 1, Expires: HLCTimestamp.Zero,
                    NoRevision: false, BaseRevision: baseRevision, BaseState: KeyValueState.Set,
                    RecoveryDeadline: HLCTimestamp.Zero, Resolution: PreparedIntentResolution.Pending);
                foreach (KahunaManager manager in cluster.Managers)
                {
                    manager.DurablePreparedIntentStore.Apply(new PrepareIntentCommand(competitor), partition);
                    manager.DurablePreparedIntentStore.Apply(new ResolveIntentCommand(competitorTx, 1, key, Commit: true), partition);
                    manager.DurablePreparedIntentStore.Apply(new RemoveIntentCommand(competitorTx, 1, key), partition);
                    await WaitUntilAsync(() =>
                        manager.DurablePreparedIntentStore.TryGetLedgerHead(partition, key, out long head, out _, out _) && head > baseRevision);
                }

                long staleBaseBefore = DurableTransactionMetrics.OnePhaseGatedCommitStaleBaseRejectionsCount;

                await Heal(cluster, holder, coordinator, partition);

                // Every replica applied the stalled bundle and refused its commit for the same reason.
                await AssertBundleRejectedOnEveryReplica(cluster, victim);
                Assert.True(DurableTransactionMetrics.OnePhaseGatedCommitStaleBaseRejectionsCount >= staleBaseBefore + 3,
                    "each of the three replicas must have counted the stale-base rejection");

                // The retry re-proposes the bundle (its own intent still holds the key), the gate refuses again,
                // and the coordinator drives the truthful conflict abort.
                KeyValueResponseType terminal = await CommitToTerminal(coordinator, victim, ct);
                Assert.Equal(KeyValueResponseType.Aborted, terminal);

                await AssertRecordOnEveryReplica(cluster, victim, TransactionDecision.Abort, rejectedBundles: 1);

                // The competitor's write survives; the victim's never surfaces.
                Assert.Equal("101", await ReadValue(cluster.Managers[0], key, ct));
            });
        }
        finally
        {
            await cluster.Leave();
        }
    }

    /// <summary>
    /// The write-skew shape: the stalled bundle carried a read-only dependency on the anchor partition, and a
    /// competitor committed that key before the bundle applied. The apply-time read check rejects it on every
    /// replica; the retry's own validation then finds the moved read and aborts.
    /// </summary>
    [Fact]
    public async Task StalledBundle_ReadDependencyMoved_IsRejectedOnEveryReplica()
    {
        CancellationToken ct = TestContext.Current.CancellationToken;
        Cluster cluster = await Assemble(applyTimeValidation: true);

        try
        {
            await RunUnderStableLeadership(cluster.Rafts[0], Partitions, async () =>
            {
                string key = "atv-skew/" + Guid.NewGuid().ToString("N")[..8];
                await SeedDurable(cluster, key, "100");
                int partition = PartitionOf(cluster.Managers[0], key);
                string readKey = KeyRoutedTo(cluster.Managers[0], "atv-skew-read", partition);
                await SeedDurable(cluster, readKey, "1");
                int leader = await cluster.LeaderIndexOf(partition, ct);
                KahunaManager coordinator = cluster.Managers[leader];

                (TransactionHandle victim, long readRevision) = await StartAndRead(coordinator, KeyRoutedTo(coordinator, "atv-coord", partition), readKey, ct);
                await Write(coordinator, victim, key, "99", ct);

                BatchTap holder = await StallCommit(cluster, coordinator, victim, ct);

                KeyValueTransactionResult competitor = await RetryOnMustRetry(
                    coordinator, Encoding.UTF8.GetBytes($"BEGIN SET `{readKey}` '2' COMMIT END"), null, null);
                Assert.Equal(KeyValueResponseType.Set, competitor.Type);
                foreach (KahunaManager manager in cluster.Managers)
                    await WaitUntilAsync(() =>
                        manager.DurablePreparedIntentStore.TryGetLedgerHead(partition, readKey, out long head, out _, out _) && head > readRevision);

                long staleReadBefore = DurableTransactionMetrics.OnePhaseGatedCommitStaleReadRejectionsCount;

                await Heal(cluster, holder, coordinator, partition);

                await AssertBundleRejectedOnEveryReplica(cluster, victim);
                Assert.True(DurableTransactionMetrics.OnePhaseGatedCommitStaleReadRejectionsCount >= staleReadBefore + 3);

                Assert.Equal(KeyValueResponseType.Aborted, await CommitToTerminal(coordinator, victim, ct));
                await AssertRecordOnEveryReplica(cluster, victim, TransactionDecision.Abort, rejectedBundles: 1);
                Assert.Equal("100", await ReadValue(cluster.Managers[0], key, ct));
            });
        }
        finally
        {
            await cluster.Leave();
        }
    }

    /// <summary>
    /// A foreign undecided intent on the read key at the bundle's apply — a competitor's write this
    /// transaction's validation never saw — rejects it on every replica. Once that intent aborts and is
    /// removed, the read is current again and the retry commits.
    /// </summary>
    [Fact]
    public async Task StalledBundle_ReadDependencyUnderAForeignLiveIntent_IsRejected_ThenCommitsOnceItClears()
    {
        CancellationToken ct = TestContext.Current.CancellationToken;

        // The competitor is injected straight into the intent stores, so this test needs no short lease. The
        // victim's own staged intent must stay live across the stall: a lapsed intent let snapshot reads step over
        // the staged write, and the retry is then refused instead of committing.
        Cluster cluster = await Assemble(applyTimeValidation: true, config => config.StagedWriteIntentLeaseMs = 30_000);

        try
        {
            await RunUnderStableLeadership(cluster.Rafts[0], Partitions, async () =>
            {
                string key = "atv-intent/" + Guid.NewGuid().ToString("N")[..8];
                await SeedDurable(cluster, key, "100");
                int partition = PartitionOf(cluster.Managers[0], key);
                string readKey = KeyRoutedTo(cluster.Managers[0], "atv-intent-read", partition);
                await SeedDurable(cluster, readKey, "1");
                int leader = await cluster.LeaderIndexOf(partition, ct);
                KahunaManager coordinator = cluster.Managers[leader];

                (TransactionHandle victim, _) = await StartAndRead(coordinator, KeyRoutedTo(coordinator, "atv-coord", partition), readKey, ct);
                await Write(coordinator, victim, key, "99", ct);

                BatchTap holder = await StallCommit(cluster, coordinator, victim, ct);

                // A competitor's prepared, undecided intent on the read key, present on every replica.
                HLCTimestamp foreignTx = new(0, victim.TransactionId.L + 1, 0);
                PreparedIntent foreign = new(
                    foreignTx, 1, readKey, ManifestHash: 42, RecordAnchorKey: readKey, CommitTimestamp: new HLCTimestamp(0, foreignTx.L + 1, 0),
                    State: KeyValueState.Set, Value: "9"u8.ToArray(), Bucket: null, Revision: 5, Expires: HLCTimestamp.Zero,
                    NoRevision: false, BaseRevision: PreparedIntent.UnknownBaseRevision, BaseState: KeyValueState.Undefined,
                    RecoveryDeadline: HLCTimestamp.Zero, Resolution: PreparedIntentResolution.Pending);
                foreach (KahunaManager manager in cluster.Managers)
                    manager.DurablePreparedIntentStore.ImportIntents([foreign]);

                long staleReadBefore = DurableTransactionMetrics.OnePhaseGatedCommitStaleReadRejectionsCount;

                await Heal(cluster, holder, coordinator, partition);

                await AssertBundleRejectedOnEveryReplica(cluster, victim);
                Assert.True(DurableTransactionMetrics.OnePhaseGatedCommitStaleReadRejectionsCount >= staleReadBefore + 3);

                // The competitor aborts and settles; the read is current again.
                foreach (KahunaManager manager in cluster.Managers)
                {
                    manager.DurablePreparedIntentStore.Apply(new ResolveIntentCommand(foreignTx, 1, readKey, Commit: false), partition);
                    manager.DurablePreparedIntentStore.Apply(new RemoveIntentCommand(foreignTx, 1, readKey), partition);
                }

                Assert.Equal(KeyValueResponseType.Committed, await CommitToTerminal(coordinator, victim, ct));
                await AssertRecordOnEveryReplica(cluster, victim, TransactionDecision.Commit, rejectedBundles: 1);
                Assert.Equal("99", await ReadValue(cluster.Managers[0], key, ct));
            });
        }
        finally
        {
            await cluster.Leave();
        }
    }

    /// <summary>
    /// A transaction older than the ledger's retention horizon cannot have its base verified — a pruned head is
    /// indistinguishable from "no commit happened" — so the gate refuses it deterministically on every replica.
    /// </summary>
    [Fact]
    public async Task StalledBundle_OlderThanTheRetentionHorizon_IsRefusedOnEveryReplica()
    {
        CancellationToken ct = TestContext.Current.CancellationToken;
        Cluster cluster = await Assemble(applyTimeValidation: true, config => config.StagedBaseFenceRetentionMs = 1_000);

        try
        {
            await RunUnderStableLeadership(cluster.Rafts[0], Partitions, async () =>
            {
                string key = "atv-stale/" + Guid.NewGuid().ToString("N")[..8];
                await SeedDurable(cluster, key, "100");
                int partition = PartitionOf(cluster.Managers[0], key);
                int leader = await cluster.LeaderIndexOf(partition, ct);
                KahunaManager coordinator = cluster.Managers[leader];

                (TransactionHandle victim, _) = await StartAndRead(coordinator, KeyRoutedTo(coordinator, "atv-coord", partition), key, ct);
                await Write(coordinator, victim, key, "99", ct);

                BatchTap holder = await StallCommit(cluster, coordinator, victim, ct);

                // Let the transaction age past the horizon, then move the partition's watermark past it with
                // an unrelated key's commit.
                await Task.Delay(1_200, ct);
                string other = KeyRoutedTo(coordinator, "atv-stale-other", partition);
                await SeedDurable(cluster, other, "1");
                foreach (KahunaManager manager in cluster.Managers)
                    await WaitUntilAsync(() => manager.DurablePreparedIntentStore.GetLedgerWatermark(partition).L > victim.TransactionId.L + 1_000);

                long staleBaseBefore = DurableTransactionMetrics.OnePhaseGatedCommitStaleBaseRejectionsCount;

                await Heal(cluster, holder, coordinator, partition);

                await AssertBundleRejectedOnEveryReplica(cluster, victim);
                Assert.True(DurableTransactionMetrics.OnePhaseGatedCommitStaleBaseRejectionsCount >= staleBaseBefore + 3);

                Assert.Equal(KeyValueResponseType.Aborted, await CommitToTerminal(coordinator, victim, ct));
                Assert.Equal("100", await ReadValue(cluster.Managers[0], key, ct));
            });
        }
        finally
        {
            await cluster.Leave();
        }
    }

    /// <summary>
    /// A head behind the validated base means non-transactional writes advanced the key after that commit; the
    /// ledger can attest nothing newer, so the stalled bundle is admitted on every replica and the transaction
    /// commits — the two-phase fence's rule, kept.
    /// </summary>
    [Fact]
    public async Task StalledBundle_HeadBehindTheBase_IsAdmittedOnEveryReplica()
    {
        CancellationToken ct = TestContext.Current.CancellationToken;
        Cluster cluster = await Assemble(applyTimeValidation: true);

        try
        {
            await RunUnderStableLeadership(cluster.Rafts[0], Partitions, async () =>
            {
                string key = "atv-behind/" + Guid.NewGuid().ToString("N")[..8];
                await SeedDurable(cluster, key, "100");
                int partition = PartitionOf(cluster.Managers[0], key);
                int leader = await cluster.LeaderIndexOf(partition, ct);
                KahunaManager coordinator = cluster.Managers[leader];
                long head = await LedgerHeadRevision(coordinator, partition, key);

                // A non-transactional write advances the key past the remembered head.
                (KeyValueResponseType setType, _, _) = await coordinator.LocateAndTrySetKeyValue(
                    HLCTimestamp.Zero, key, "110"u8.ToArray(), null, -1, KeyValueFlags.None, 0, KeyValueDurability.Persistent, ct);
                Assert.Equal(KeyValueResponseType.Set, setType);

                (TransactionHandle handle, long baseRevision) = await StartAndRead(coordinator, KeyRoutedTo(coordinator, "atv-coord", partition), key, ct);
                Assert.True(baseRevision > head);
                await Write(coordinator, handle, key, "120", ct);

                BatchTap holder = await StallCommit(cluster, coordinator, handle, ct);
                await Heal(cluster, holder, coordinator, partition);

                await AssertRecordOnEveryReplica(cluster, handle, TransactionDecision.Commit, rejectedBundles: 0);

                Assert.Equal(KeyValueResponseType.Committed, await CommitToTerminal(coordinator, handle, ct));
                Assert.Equal("120", await ReadValue(cluster.Managers[0], key, ct));
            });
        }
        finally
        {
            await cluster.Leave();
        }
    }

    /// <summary>
    /// A second read-modify-write behind a stalled bundle: the first transaction's staged intent is claimed for
    /// its commit and outlives its lease, so the second writer reads the base but cannot stage over the key
    /// while the first bundle is in flight. Once the heal commits the first, the second is released, and its
    /// commit finds its read moved; it is never told Committed.
    /// </summary>
    [Fact]
    public async Task SecondWriter_BehindAStalledBundle_IsExcludedWhileItIsInFlight_AndNeverToldCommitted()
    {
        CancellationToken ct = TestContext.Current.CancellationToken;
        Cluster cluster = await Assemble(applyTimeValidation: true);

        try
        {
            await RunUnderStableLeadership(cluster.Rafts[0], Partitions, async () =>
            {
                string key = "atv-second/" + Guid.NewGuid().ToString("N")[..8];
                await SeedDurable(cluster, key, "100");
                int partition = PartitionOf(cluster.Managers[0], key);
                int leader = await cluster.LeaderIndexOf(partition, ct);
                KahunaManager coordinator = cluster.Managers[leader];
                string coordinatorKey = KeyRoutedTo(coordinator, "atv-coord", partition);

                (TransactionHandle first, _) = await StartAndRead(coordinator, coordinatorKey, key, ct);
                await Write(coordinator, first, key, "first", ct);
                BatchTap holder = await StallCommit(cluster, coordinator, first, ct);

                (TransactionHandle second, _) = await StartAndRead(coordinator, coordinatorKey, key, ct);

                (KeyValueResponseType excluded, _, _) = await coordinator.LocateAndTrySetKeyValue(
                    second.TransactionId, key, "second"u8.ToArray(), null, -1, KeyValueFlags.None, 0,
                    KeyValueDurability.Persistent, ct,
                    coordinatorKey: second.CoordinatorKey, operationId: TransactionOperationId.NewRandom());
                Assert.Equal(KeyValueResponseType.MustRetry, excluded);

                // The heal delivers the first bundle immediately ahead of the first's own retried proposal.
                holder.InjectStalledBeforeNext = true;
                Assert.Equal(KeyValueResponseType.Committed, await CommitToTerminal(coordinator, first, ct));
                await AssertRecordOnEveryReplica(cluster, first, TransactionDecision.Commit, rejectedBundles: 0);

                // Released, the second writer stages over the new head at most; its read moved, so it never commits.
                (KeyValueResponseType late, _, _) = await RetryOnMustRetryAsync(
                    () => coordinator.LocateAndTrySetKeyValue(
                        second.TransactionId, key, "second"u8.ToArray(), null, -1, KeyValueFlags.None, 0,
                        KeyValueDurability.Persistent, ct,
                        coordinatorKey: second.CoordinatorKey, operationId: TransactionOperationId.NewRandom()),
                    r => r.Type);
                KeyValueResponseType terminalSecond = late == KeyValueResponseType.Set ? await CommitToTerminal(coordinator, second, ct) : late;
                Assert.NotEqual(KeyValueResponseType.Committed, terminalSecond);

                Assert.Equal("first", await ReadValue(cluster.Managers[0], key, ct));
            });
        }
        finally
        {
            await cluster.Leave();
        }
    }
}
