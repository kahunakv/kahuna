using System.Collections.Concurrent;
using System.Globalization;
using System.Text;
using Kahuna.Server.KeyValues;
using Kahuna.Server.KeyValues.Ranges;
using Kahuna.Server.KeyValues.Transactions.Data;
using Kahuna.Server.Tests.Simulation.History;
using Kahuna.Shared.Communication.Rest;
using Kahuna.Shared.KeyValue;
using Kahuna.Shared.Locks;
using Kahuna.Shared.Routing;
using Kahuna.Shared.Sequences;
using Kommander;
using Kommander.Data;
using Kommander.System;
using Kommander.Time;

namespace Kahuna.Server.Tests.Simulation;

/// <summary>
/// The clients of a simulation run. Each operation goes through one node, runs while the harness steps, and adds one
/// entry to the history of its workload. The checkers in <c>Simulation/History</c> read the histories.
/// <para>
/// <b>Outcomes.</b> An operation that fails before it asks for a commit took no effect (<see cref="OpOutcome.Fail"/>).
/// A commit that answers <c>Committed</c> took effect (<see cref="OpOutcome.Ok"/>), and one that answers
/// <c>Aborted</c> did not. After every other answer of a commit, and after an exception during a commit, the client
/// does what a client session does: it sends the commit again with the same handle (<see cref="CommitRetries"/>
/// times), and then rolls the transaction back, with the same retries. A rollback that answers <c>RolledBack</c> fenced the commit with a
/// durable abort, so the transaction did not take effect. Any other end leaves the outcome
/// <see cref="OpOutcome.Unknown"/>.
/// </para>
/// <para>
/// <b>Order.</b> <see cref="Invoke"/> and <see cref="Complete"/> positions come from one counter that every client
/// shares, so the order of two operations that did not overlap is their real order. The lock history uses
/// simulated milliseconds instead, because the checker compares them with lease lengths.
/// </para>
/// <para>
/// <b>Coordinators.</b> Each transaction gives a coordinator key, which selects the partition whose leader coordinates
/// it. Without a key the server makes a random one. A transaction that names no coordinator makes its key from the seed
/// of the cluster, the position of its operation in the order of the <see cref="Start"/> calls, and its position in that
/// operation, so a plan that runs again gives it the same coordinator partition.
/// </para>
/// </summary>
internal sealed class SimulationClient
{
    /// <summary>The time a client gives an operation, in simulated milliseconds.</summary>
    public const int OperationTimeoutMilliseconds = 10_000;

    /// <summary>
    /// The commits a client sends again after a commit that has no terminal outcome, before it rolls back. The
    /// rollback is also sent again this many times while it answers MustRetry.
    /// </summary>
    public const int CommitRetries = 4;

    /// <summary>The wait before the first commit retry, in simulated milliseconds. It doubles for each retry.</summary>
    public const int CommitRetryDelayMilliseconds = 100;

    /// <summary>
    /// The time a client gives a range split or a merge pass, in simulated milliseconds. A move can hold its quiesce
    /// for 30 simulated seconds, and the copy and the cutover run in that time.
    /// </summary>
    public const int RangeMoveTimeoutMilliseconds = 60_000;

    /// <summary>
    /// The lease of a range lock of a locked append, in simulated milliseconds. It is longer than the timeout of the
    /// transaction, so the lease does not end under a transaction that still runs.
    /// </summary>
    public const int RangeLockLeaseMilliseconds = 10_000;

    /// <summary>The range lock calls a client sends again after an answer that asks for a retry.</summary>
    public const int RangeLockRetries = 3;

    /// <summary>The wait before the first retry of a range lock call, in simulated milliseconds. It doubles for each retry.</summary>
    public const int RangeLockRetryDelayMilliseconds = 50;

    /// <summary>The size under which a merge pass of this client merges two ranges: larger than any range of a run.</summary>
    public const int MergeAnySize = 1_000;

    /// <summary>The time a client gives one change of a replication factor, in simulated milliseconds.</summary>
    public const int ReplicationFactorTimeoutMilliseconds = 10_000;

    private readonly KahunaSimulationCluster cluster;

    private readonly Lock gate = new();

    private readonly List<(Task Task, string? Label)> outstanding = [];

    /// <summary>
    /// The record anchor that a transactional write answered, by transaction, until the commit or the rollback of the
    /// transaction takes it. A client keeps the anchor on its handle, so a commit or a rollback that it sends again
    /// after the node of the session is lost can reach the record.
    /// </summary>
    private readonly ConcurrentDictionary<HLCTimestamp, string> recordAnchors = new();

    private long sequence;

    private int nextId;

    private int nextValue;

    private HLCTimestamp latestSnapshotCommit = HLCTimestamp.Zero;

    /// <summary>Operations that <see cref="Start"/> started and that did not reach their first wait yet.</summary>
    private int queuedStarts;

    /// <summary>Operations that <see cref="Start"/> started.</summary>
    private int startedOperations;

    /// <summary>
    /// The coordinator keys of the transactions that run outside <see cref="Start"/>, such as the starting balances.
    /// They have their own count, because the number of their attempts can differ between two runs of one plan.
    /// </summary>
    private readonly CoordinatorKeySource directCoordinatorKeys;

    public SimulationClient(KahunaSimulationCluster cluster, SimulationKeys? keys = null)
    {
        this.cluster = cluster;
        Keys = keys ?? SimulationKeys.Hashed;
        directCoordinatorKeys = new CoordinatorKeySource(CoordinatorKeyPrefix("direct"));
        cluster.TrackQueuedWork(() => Volatile.Read(ref queuedStarts));
    }

    /// <summary>The names of the keys that the workloads write.</summary>
    public SimulationKeys Keys { get; }

    /// <summary>
    /// Runs the body of each operation that <see cref="Start"/> starts. The default queues it to the thread pool. A
    /// test gives one that starts the body late.
    /// </summary>
    internal Func<Func<Task>, Task> StartQueue { get; set; } = static body => Task.Run(body);

    public List<RegisterOp> Registers { get; } = [];

    public List<AppendTxn> Appends { get; } = [];

    public List<BankRead> BankReads { get; } = [];

    public List<BankTransfer> Transfers { get; } = [];

    public List<LockOp> Locks { get; } = [];

    public List<SequenceOp> Sequences { get; } = [];

    public List<SnapshotWrite> SnapshotWrites { get; } = [];

    public List<SnapshotRead> SnapshotReads { get; } = [];

    /// <summary>The number of rows that each <see cref="CountAndInsertAsync"/> saw, with its outcome.</summary>
    public List<(int Count, OpOutcome Outcome)> CountedInserts { get; } = [];

    /// <summary>The range splits, the merge passes and the replication factor changes of the run, with what each did.</summary>
    public List<ClusterMove> Moves { get; } = [];

    /// <summary>See <see cref="HeldRangeLocks"/>. Guarded by <see cref="gate"/>.</summary>
    private readonly List<HeldRangeLock> heldRangeLocks = [];

    /// <summary>The data partition on which each replica slot set a replication factor, by slot. Guarded by <see cref="gate"/>.</summary>
    private readonly Dictionary<int, int> trimmedPartitions = [];

    /// <summary>The accounts of the bank workload, after <see cref="SetUpBankAsync"/>.</summary>
    public IReadOnlyList<string> Accounts { get; private set; } = [];

    /// <summary>The total of the accounts, after <see cref="SetUpBankAsync"/>.</summary>
    public long BankTotal { get; private set; }

    /// <summary>The keys that the snapshot workload writes together.</summary>
    public IReadOnlyList<string> SnapshotKeys => Keys.SnapshotKeys;

    /// <summary>The operations that have not finished.</summary>
    public int OutstandingCount
    {
        get
        {
            lock (gate)
                return outstanding.Count(operation => !operation.Task.IsCompleted);
        }
    }

    /// <summary>An operation that runs this long or longer, in simulated milliseconds, is written to the journal.</summary>
    public const long SlowOperationMilliseconds = 5_000;

    /// <summary>
    /// What the operations that <see cref="Start"/> starts from now on are for, such as the plan action that started
    /// them. The journal names it for a slow operation. Set by the plan thread only.
    /// </summary>
    public string? Label { get; set; }

    /// <summary>The label of the operation that runs on this flow, for the record of a call that a client abandons.</summary>
    private static readonly AsyncLocal<string?> operationLabel = new();

    /// <summary>The coordinator keys of the operation that runs on this flow, or null outside <see cref="Start"/>.</summary>
    private static readonly AsyncLocal<CoordinatorKeySource?> operationCoordinatorKeys = new();

    /// <summary>Makes the coordinator keys of one operation: a prefix and a count.</summary>
    private sealed class CoordinatorKeySource(string prefix)
    {
        private int count;

        public string Next() => prefix + Interlocked.Increment(ref count).ToString(CultureInfo.InvariantCulture);
    }

    private string CoordinatorKeyPrefix(string operation) =>
        string.Create(CultureInfo.InvariantCulture, $"sim-{cluster.Options.Seed}-{operation}-");

    /// <summary>Starts an operation in the background and keeps it until <see cref="DrainAsync"/>.</summary>
    public void Start(Func<Task> operation)
    {
        string? label = Label;
        long started = cluster.Clock.LogicalMilliseconds;

        // A settle does not end until the operation reaches its first wait, so a step cannot crash a node in front of
        // an operation that the plan already started.
        Interlocked.Increment(ref queuedStarts);

        // Numbered here and not in the body: the bodies start on the thread pool in any order.
        int number = Interlocked.Increment(ref startedOperations);
        CoordinatorKeySource coordinatorKeys = new(CoordinatorKeyPrefix(number.ToString(CultureInfo.InvariantCulture)));

        Task task = StartQueue(async () =>
        {
            operationLabel.Value = label;
            operationCoordinatorKeys.Value = coordinatorKeys;

            try
            {
                Task running;

                // The thread can lose the processor at any point in front of the first call of the operation, and no
                // counter of the cluster shows that. The count therefore drops after the operation gave back its task.
                try
                {
                    running = operation();
                }
                finally
                {
                    Interlocked.Decrement(ref queuedStarts);
                }

                await running.ConfigureAwait(false);
            }
            finally
            {
                long elapsed = cluster.Clock.LogicalMilliseconds - started;

                if (elapsed >= SlowOperationMilliseconds)
                    cluster.Record($"slow operation: {label ?? "unlabeled"} took {elapsed} ms");
            }
        });

        lock (gate)
            outstanding.Add((task, label));
    }

    /// <summary>Drives the run until every started operation finished.</summary>
    public async Task DrainAsync(CancellationToken cancellationToken)
    {
        (Task Task, string? Label)[] operations;

        lock (gate)
            operations = outstanding.ToArray();

        Task[] tasks = new Task[operations.Length];

        for (int i = 0; i < operations.Length; i++)
            tasks[i] = operations[i].Task;

        try
        {
            await cluster.DriveAsync(Task.WhenAll(tasks), cancellationToken).ConfigureAwait(false);
        }
        catch (TimeoutException)
        {
            IEnumerable<string> running = operations
                .Where(operation => !operation.Task.IsCompleted)
                .Select(operation => operation.Label ?? "unlabeled");

            cluster.Record("operations still running at the end of the drain: " + string.Join("; ", running));
            throw;
        }
    }

    private long Tick() => Interlocked.Increment(ref sequence);

    private int NextId() => Interlocked.Increment(ref nextId);

    /// <summary>A value that no other operation of this client writes.</summary>
    public int NextValue() => Interlocked.Increment(ref nextValue);

    /// <summary>
    /// The connection to the incarnation of the node that runs now, or null when the node does not run. The calls of an
    /// operation go to that incarnation only, as the calls of a client go over one connection.
    /// </summary>
    private SimulatedNodeConnection? Through(int nodeIndex)
    {
        KahunaSimulationNode node = cluster.GetNode(nodeIndex);
        return node.IsRunning ? new SimulatedNodeConnection(node, cluster.AbandonedCalls, operationLabel.Value) : null;
    }

    private CancellationTokenSource Timeout(int nodeIndex) =>
        cluster.GetNode(nodeIndex).Clock.CreateCancellationTokenSource(OperationTimeoutMilliseconds);

    private static byte[] Encode(string value) => Encoding.UTF8.GetBytes(value);

    private static string? Decode(ReadOnlyKeyValueEntry? entry) => entry?.Value is { } bytes ? Encoding.UTF8.GetString(bytes) : null;

    /// <summary>Writes <paramref name="value"/> to a register key in one transaction.</summary>
    public async Task RegisterWriteAsync(int nodeIndex, string key, string value)
    {
        int id = NextId();
        long invoke = Tick();
        OpOutcome outcome = await CommitWritesAsync(nodeIndex, [(key, value)], KeyValueTransactionLocking.Pessimistic).ConfigureAwait(false);
        long complete = outcome == OpOutcome.Unknown ? long.MaxValue : Tick();

        lock (gate)
            Registers.Add(new RegisterOp(id, nodeIndex, key, RegisterOpKind.Write, value, invoke, complete, outcome));
    }

    /// <summary>Reads a register key outside a transaction. True when the read answered.</summary>
    public async Task<bool> RegisterReadAsync(int nodeIndex, string key)
    {
        int id = NextId();
        long invoke = Tick();
        OpOutcome outcome = OpOutcome.Unknown;
        string? value = null;

        SimulatedNodeConnection? connection = Through(nodeIndex);

        if (connection is not null)
        {
            using CancellationTokenSource timeout = Timeout(nodeIndex);

            try
            {
                (KeyValueResponseType type, ReadOnlyKeyValueEntry? entry) = await connection.CallAsync(
                    nameof(IKahuna.LocateAndTryGetValue),
                    kahuna => kahuna.LocateAndTryGetValue(
                        HLCTimestamp.Zero, key, -1, HLCTimestamp.Zero, KeyValueDurability.Persistent, timeout.Token),
                    timeout.Token).ConfigureAwait(false);

                if (type == KeyValueResponseType.Get)
                {
                    outcome = OpOutcome.Ok;
                    value = Decode(entry);
                }
                else if (type == KeyValueResponseType.DoesNotExist)
                {
                    outcome = OpOutcome.Ok;
                }
            }
            catch (Exception ex) when (ex is OperationCanceledException or KahunaServerException or ObjectDisposedException or InvalidOperationException)
            {
                // A read that did not answer saw nothing the checker can use.
            }
        }

        long complete = Tick();

        lock (gate)
            Registers.Add(new RegisterOp(id, nodeIndex, key, RegisterOpKind.Read, value, invoke, complete, outcome));

        return outcome == OpOutcome.Ok;
    }

    /// <summary>
    /// Reads a list key outside a transaction, as the final read of the list-append history: it must hold every append
    /// that committed. A read that does not answer adds nothing. True when the read answered.
    /// </summary>
    public async Task<bool> FinalListReadAsync(int nodeIndex, string key)
    {
        int id = NextId();
        long invoke = Tick();
        SimulatedNodeConnection? connection = Through(nodeIndex);

        if (connection is null)
            return false;

        using CancellationTokenSource timeout = Timeout(nodeIndex);
        string? text;

        try
        {
            (KeyValueResponseType type, ReadOnlyKeyValueEntry? entry) = await connection.CallAsync(
                nameof(IKahuna.LocateAndTryGetValue),
                kahuna => kahuna.LocateAndTryGetValue(
                    HLCTimestamp.Zero, key, -1, HLCTimestamp.Zero, KeyValueDurability.Persistent, timeout.Token),
                timeout.Token).ConfigureAwait(false);

            if (type == KeyValueResponseType.Get)
                text = Decode(entry);
            else if (type == KeyValueResponseType.DoesNotExist)
                text = null;
            else
                return false;
        }
        catch (Exception ex) when (ex is OperationCanceledException or KahunaServerException or ObjectDisposedException or InvalidOperationException)
        {
            return false;
        }

        long complete = Tick();

        lock (gate)
            Appends.Add(new AppendTxn(id, nodeIndex, [new AppendMop(false, key, Read: ParseList(text))], invoke, complete, OpOutcome.Ok, Final: true));

        return true;
    }

    /// <summary>
    /// One list-append transaction: reads <paramref name="readKey"/>, then appends a new value to
    /// <paramref name="appendKey"/> by a read and a write of its list, and the same value to
    /// <paramref name="secondAppendKey"/> when it is given.
    /// </summary>
    public async Task AppendAsync(int nodeIndex, string readKey, string appendKey, string? secondAppendKey = null)
    {
        int id = NextId();
        int value = NextValue();
        long invoke = Tick();
        List<AppendMop> mops = [];

        OpOutcome outcome = await InTransactionAsync(nodeIndex, "append", KeyValueTransactionLocking.Optimistic, async (connection, handle, ct) =>
        {
            if (!string.Equals(readKey, appendKey, StringComparison.Ordinal))
            {
                (bool readOk, string? readText) = await TransactionalReadAsync(connection, handle, readKey, ct).ConfigureAwait(false);
                if (!readOk)
                    return false;

                mops.Add(new AppendMop(false, readKey, Read: ParseList(readText)));
            }

            (bool ok, string? current) = await TransactionalReadAsync(connection, handle, appendKey, ct).ConfigureAwait(false);
            if (!ok)
                return false;

            List<int> list = ParseList(current);
            mops.Add(new AppendMop(false, appendKey, Read: list.ToArray()));

            list.Add(value);
            mops.Add(AppendMop.Append(appendKey, value));

            if (!await TransactionalWriteAsync(connection, handle, appendKey, string.Join(',', list), ct).ConfigureAwait(false))
                return false;

            if (secondAppendKey is null)
                return true;

            (bool secondOk, string? second) = await TransactionalReadAsync(connection, handle, secondAppendKey, ct).ConfigureAwait(false);
            if (!secondOk)
                return false;

            List<int> secondList = ParseList(second);
            mops.Add(new AppendMop(false, secondAppendKey, Read: secondList.ToArray()));

            secondList.Add(value);
            mops.Add(AppendMop.Append(secondAppendKey, value));

            return await TransactionalWriteAsync(connection, handle, secondAppendKey, string.Join(',', secondList), ct).ConfigureAwait(false);
        }).ConfigureAwait(false);

        long complete = outcome == OpOutcome.Unknown ? long.MaxValue : Tick();

        lock (gate)
            Appends.Add(new AppendTxn(id, nodeIndex, mops, invoke, complete, outcome));
    }

    /// <summary>
    /// One list-append transaction that takes range locks and has no read validation, so its locks alone keep it
    /// serializable. It takes a Shared lock on <paramref name="readKey"/> and reads it, takes a Shared lock on
    /// <paramref name="appendKey"/> and reads it, waits <paramref name="holdMilliseconds"/> of simulated time, takes an
    /// Exclusive lock on <paramref name="appendKey"/>, and writes its list. Each lock covers one key and lasts to the
    /// commit. During the wait the Shared locks are in <see cref="HeldRangeLocks"/>.
    /// </summary>
    public async Task LockedAppendAsync(int nodeIndex, string readKey, string appendKey, int holdMilliseconds)
    {
        int id = NextId();
        int value = NextValue();
        long invoke = Tick();
        List<AppendMop> mops = [];

        OpOutcome outcome = await InTransactionAsync(nodeIndex, "locked append", KeyValueTransactionLocking.Pessimistic, async (connection, handle, ct) =>
        {
            List<HeldRangeLock> shared = new(2);

            if (!string.Equals(readKey, appendKey, StringComparison.Ordinal))
            {
                if (!await AcquirePointRangeLockAsync(connection, handle, readKey, RangeLockMode.Shared, ct).ConfigureAwait(false))
                    return false;

                shared.Add(new HeldRangeLock(handle.TransactionId, KeySpaceOf(readKey), readKey));

                (bool readOk, string? readText) = await TransactionalReadAsync(connection, handle, readKey, ct).ConfigureAwait(false);
                if (!readOk)
                    return false;

                mops.Add(new AppendMop(false, readKey, Read: ParseList(readText)));
            }

            if (!await AcquirePointRangeLockAsync(connection, handle, appendKey, RangeLockMode.Shared, ct).ConfigureAwait(false))
                return false;

            shared.Add(new HeldRangeLock(handle.TransactionId, KeySpaceOf(appendKey), appendKey));

            (bool ok, string? current) = await TransactionalReadAsync(connection, handle, appendKey, ct).ConfigureAwait(false);
            if (!ok)
                return false;

            List<int> list = ParseList(current);
            mops.Add(new AppendMop(false, appendKey, Read: list.ToArray()));

            if (holdMilliseconds > 0)
            {
                lock (gate)
                    heldRangeLocks.AddRange(shared);

                try
                {
                    await Task.Delay(TimeSpan.FromMilliseconds(holdMilliseconds), cluster.GetNode(nodeIndex).Clock.TimeProvider, ct).ConfigureAwait(false);
                }
                finally
                {
                    // Before the next call of the transaction: that call or its failure can release a lock.
                    lock (gate)
                        heldRangeLocks.RemoveAll(shared.Contains);
                }
            }

            if (!await AcquirePointRangeLockAsync(connection, handle, appendKey, RangeLockMode.Exclusive, ct).ConfigureAwait(false))
                return false;

            list.Add(value);
            mops.Add(AppendMop.Append(appendKey, value));

            return await TransactionalWriteAsync(connection, handle, appendKey, string.Join(',', list), ct).ConfigureAwait(false);
        }).ConfigureAwait(false);

        long complete = outcome == OpOutcome.Unknown ? long.MaxValue : Tick();

        lock (gate)
            Appends.Add(new AppendTxn(id, nodeIndex, mops, invoke, complete, outcome));
    }

    /// <summary>
    /// One optimistic transaction that takes a Shared lock of <paramref name="leaseMilliseconds"/> on a whole key space,
    /// scans it, waits <paramref name="holdMilliseconds"/> of simulated time, and inserts a row whose value is the number
    /// of rows that it saw. With <paramref name="besideKey"/> it writes the number to that key too. The scan reads no
    /// key that a later insert changes, so only the lock keeps two of these transactions from the same number.
    /// </summary>
    public async Task CountAndInsertAsync(int nodeIndex, string keySpace, string? besideKey, int leaseMilliseconds, int holdMilliseconds)
    {
        int count = -1;

        OpOutcome outcome = await InTransactionAsync(nodeIndex, "count and insert", KeyValueTransactionLocking.Optimistic, async (connection, handle, ct) =>
        {
            (KeyValueResponseType locked, _) = await connection.CallAsync(
                nameof(IKahuna.LocateAndTryAcquireRangeLock),
                kahuna => kahuna.LocateAndTryAcquireRangeLock(
                    handle.TransactionId, keySpace, null, true, null, false, leaseMilliseconds, KeyValueDurability.Persistent, RangeLockMode.Shared, ct,
                    handle.CoordinatorKey, TransactionOperationId.NewRandom()),
                ct).ConfigureAwait(false);

            if (locked != KeyValueResponseType.Locked)
                return false;

            KeyValueGetByRangeResult scan = await connection.CallAsync(
                nameof(IKahuna.LocateAndGetByRange),
                kahuna => kahuna.LocateAndGetByRange(
                    handle.TransactionId, keySpace, null, true, null, false, MergeAnySize, HLCTimestamp.Zero, KeyValueDurability.Persistent, ct,
                    coordinatorKey: handle.CoordinatorKey, operationId: TransactionOperationId.NewRandom()),
                ct).ConfigureAwait(false);

            if (scan.Type != KeyValueResponseType.Get || scan.HasMore)
                return false;

            count = scan.Items.Count;

            if (holdMilliseconds > 0)
                await Task.Delay(TimeSpan.FromMilliseconds(holdMilliseconds), cluster.GetNode(nodeIndex).Clock.TimeProvider, ct).ConfigureAwait(false);

            string value = count.ToString(CultureInfo.InvariantCulture);
            string row = keySpace + "/" + NextId().ToString("D6", CultureInfo.InvariantCulture);

            return await TransactionalWriteAsync(connection, handle, row, value, ct).ConfigureAwait(false)
                && (besideKey is null || await TransactionalWriteAsync(connection, handle, besideKey, value, ct).ConfigureAwait(false));
        }).ConfigureAwait(false);

        lock (gate)
            CountedInserts.Add((count, outcome));
    }

    /// <summary>
    /// The range locks of the transactions that wait between their reads and their write. A transaction sends
    /// nothing while its locks are in the list, so only the cluster can remove them from a lock table.
    /// </summary>
    public IReadOnlyList<HeldRangeLock> HeldRangeLocks()
    {
        lock (gate)
            return heldRangeLocks.ToArray();
    }

    /// <summary>The key space of a workload key: the text before its last '/'.</summary>
    private static string KeySpaceOf(string key) => key[..key.LastIndexOf('/')];

    /// <summary>
    /// Takes a range lock on one key for the transaction, and writes a refusal to the journal. A lock call that
    /// answers MustRetry or WaitingForReplication is sent again with the same operation id, up to
    /// <see cref="RangeLockRetries"/> times. With a <paramref name="wait"/> the request waits on the leader of the key.
    /// </summary>
    private async Task<bool> AcquirePointRangeLockAsync(
        SimulatedNodeConnection connection, TransactionHandle handle, string key, RangeLockMode mode, CancellationToken ct,
        KeyValueIntentWait wait = default)
    {
        string keySpace = KeySpaceOf(key);
        TransactionOperationId operationId = TransactionOperationId.NewRandom();

        for (int attempt = 0; ; attempt++)
        {
            (KeyValueResponseType type, HLCTimestamp holder) = await connection.CallAsync(
                nameof(IKahuna.LocateAndTryAcquireRangeLock),
                kahuna => kahuna.LocateAndTryAcquireRangeLock(
                    handle.TransactionId, keySpace, key, true, key, true, RangeLockLeaseMilliseconds, KeyValueDurability.Persistent, mode, ct,
                    handle.CoordinatorKey, operationId, wait),
                ct).ConfigureAwait(false);

            if (type == KeyValueResponseType.Locked)
                return true;

            bool transient = type is KeyValueResponseType.MustRetry or KeyValueResponseType.WaitingForReplication;

            if (!transient || attempt >= RangeLockRetries)
            {
                string by = holder == HLCTimestamp.Zero ? "" : $", holder {holder}";
                cluster.Record($"{mode} range lock on {key} in {handle.TransactionId} answered {type}{by}");
                return false;
            }

            await Task.Delay(TimeSpan.FromMilliseconds(RangeLockRetryDelayMilliseconds << attempt), cluster.GetNode(connection.NodeIndex).Clock.TimeProvider, ct)
                .ConfigureAwait(false);
        }
    }

    private static List<int> ParseList(string? text)
    {
        if (string.IsNullOrEmpty(text))
            return [];

        string[] parts = text.Split(',');
        List<int> list = new(parts.Length);

        foreach (string part in parts)
            list.Add(int.Parse(part, NumberStyles.Integer, CultureInfo.InvariantCulture));

        return list;
    }

    /// <summary>Writes every list as an empty one in one transaction, and drives the run until it commits. A read answers
    /// an empty list and an absent one in the same way.</summary>
    public async Task SetUpListsAsync(int lists, CancellationToken cancellationToken)
    {
        List<(string, string)> writes = new(lists);

        for (int i = 0; i < lists; i++)
            writes.Add((Keys.List(i), ""));

        for (int attempt = 0; attempt < 20; attempt++)
        {
            OpOutcome outcome = await cluster.DriveAsync(
                CommitWritesAsync(0, writes, KeyValueTransactionLocking.Pessimistic), cancellationToken).ConfigureAwait(false);

            if (outcome == OpOutcome.Ok)
                return;

            await cluster.StepAsync(cancellationToken).ConfigureAwait(false);
        }

        throw new InvalidOperationException("The empty lists did not commit in 20 attempts.");
    }

    /// <summary>Writes the starting balance of every account in one transaction, and drives the run until it commits.</summary>
    public async Task SetUpBankAsync(int accounts, long balance, CancellationToken cancellationToken)
    {
        List<(string, string)> writes = new(accounts);
        List<string> names = new(accounts);

        for (int i = 0; i < accounts; i++)
        {
            string name = Keys.Account(i);
            names.Add(name);
            writes.Add((name, balance.ToString(CultureInfo.InvariantCulture)));
        }

        for (int attempt = 0; attempt < 20; attempt++)
        {
            OpOutcome outcome = await cluster.DriveAsync(
                CommitWritesAsync(0, writes, KeyValueTransactionLocking.Pessimistic), cancellationToken).ConfigureAwait(false);

            if (outcome == OpOutcome.Ok)
            {
                Accounts = names;
                BankTotal = accounts * balance;
                return;
            }

            await cluster.StepAsync(cancellationToken).ConfigureAwait(false);
        }

        throw new InvalidOperationException("The starting balances did not commit in 20 attempts.");
    }

    /// <summary>
    /// Moves <paramref name="amount"/> from one account to another, if the source holds it, and records the transfer
    /// with its outcome. A transfer that finds too little in the source rolls back and fails.
    /// </summary>
    /// <param name="coordinator">The node that coordinates the transaction. When it is null, or leads no data partition,
    /// the repeatable key of the transaction selects the coordinator.</param>
    public async Task TransferAsync(int nodeIndex, int from, int to, long amount, int? coordinator = null)
    {
        if (from == to)
            return;

        int id = NextId();
        long invoke = Tick();
        string? coordinatorKey = coordinator is { } wanted ? await PickCoordinatorKeyAsync(wanted, id).ConfigureAwait(false) : null;

        OpOutcome outcome = await InTransactionAsync(nodeIndex, "transfer", KeyValueTransactionLocking.Optimistic, async (connection, handle, ct) =>
        {
            (bool fromOk, string? fromText) = await TransactionalReadAsync(connection, handle, Accounts[from], ct).ConfigureAwait(false);
            (bool toOk, string? toText) = await TransactionalReadAsync(connection, handle, Accounts[to], ct).ConfigureAwait(false);

            if (!fromOk || !toOk)
                return false;

            long fromBalance = long.Parse(fromText ?? "0", CultureInfo.InvariantCulture);
            long toBalance = long.Parse(toText ?? "0", CultureInfo.InvariantCulture);

            if (fromBalance < amount)
                return false;

            return await TransactionalWriteAsync(connection, handle, Accounts[from], (fromBalance - amount).ToString(CultureInfo.InvariantCulture), ct).ConfigureAwait(false)
                   && await TransactionalWriteAsync(connection, handle, Accounts[to], (toBalance + amount).ToString(CultureInfo.InvariantCulture), ct).ConfigureAwait(false);
        }, coordinatorKey: coordinatorKey).ConfigureAwait(false);

        long complete = outcome == OpOutcome.Unknown ? long.MaxValue : Tick();

        lock (gate)
            Transfers.Add(new BankTransfer(id, nodeIndex, Accounts[from], Accounts[to], amount, invoke, complete, outcome));
    }

    /// <summary>
    /// A coordinator key that hashes to a data partition that <paramref name="nodeIndex"/> leads, so this node
    /// coordinates the transaction. Null when it leads none. Each operation <paramref name="id"/> gets its own key.
    /// </summary>
    private async Task<string?> PickCoordinatorKeyAsync(int nodeIndex, int id)
    {
        int partitions = cluster.Options.InitialPartitions;

        for (int bucket = 0; bucket < partitions; bucket++)
        {
            // Data partition ids start after the meta partition.
            if (await cluster.GetLeaderIndexAsync(bucket + 1).ConfigureAwait(false) != nodeIndex)
                continue;

            for (int i = 0; ; i++)
            {
                string key = string.Create(CultureInfo.InvariantCulture, $"coordinator-{id}-{i}");

                if (HashPlacement.BucketOfKey(key, partitions) == bucket)
                    return key;
            }
        }

        cluster.Record($"node {nodeIndex} leads no data partition: the repeatable key selects the coordinator");
        return null;
    }

    /// <summary>The wait limit of a write of <see cref="WaitingTransferAsync"/> and of a lock request of
    /// <see cref="LockingTransferAsync"/>, in simulated milliseconds.</summary>
    private const int TransferWaitMilliseconds = 800;

    /// <summary>
    /// Does the work of <see cref="TransferAsync"/> as a client that waits for its keys on the server: it reads the
    /// accounts outside the transaction and writes them in batches that compare the revisions it read and carry a wait
    /// limit. A batch that finds a changed account makes the client read again. A transfer with an even id writes both
    /// accounts in one batch. One with an odd id writes them in two batches, so its second write waits while the
    /// transaction holds an account. The transaction holds its first batch for <paramref name="holdMilliseconds"/> of
    /// simulated time before it goes on.
    /// </summary>
    public async Task WaitingTransferAsync(int nodeIndex, int from, int to, long amount, int holdMilliseconds)
    {
        if (from == to)
            return;

        int id = NextId();
        long invoke = Tick();

        OpOutcome outcome = await InTransactionAsync(nodeIndex, "waiting transfer", KeyValueTransactionLocking.Optimistic, async (connection, handle, ct) =>
        {
            for (int attempt = 0; attempt < 8; attempt++)
            {
                (string? fromText, long fromRevision) = await CommittedReadAsync(connection, Accounts[from], ct).ConfigureAwait(false);
                (string? toText, long toRevision) = await CommittedReadAsync(connection, Accounts[to], ct).ConfigureAwait(false);

                if (fromText is null || toText is null)
                    continue;

                long fromBalance = long.Parse(fromText, CultureInfo.InvariantCulture);

                if (fromBalance < amount)
                    return false;

                KahunaSetKeyValueRequestItem first = WaitingItem(handle, Accounts[from], fromBalance - amount, fromRevision, holdsLocks: false);
                KahunaSetKeyValueRequestItem second = WaitingItem(
                    handle, Accounts[to], long.Parse(toText, CultureInfo.InvariantCulture) + amount, toRevision, holdsLocks: id % 2 == 1);

                bool? staged = id % 2 == 0
                    ? await WaitingWriteAsync(connection, handle, [first, second], ct).ConfigureAwait(false)
                    : await WaitingWriteAsync(connection, handle, [first], ct).ConfigureAwait(false);

                if (staged is null)
                    continue;

                if (staged.Value && holdMilliseconds > 0)
                    await Task.Delay(TimeSpan.FromMilliseconds(holdMilliseconds), cluster.GetNode(nodeIndex).Clock.TimeProvider, ct).ConfigureAwait(false);

                // The first account is held now, so a second one that changed ends the transfer.
                return staged.Value && (id % 2 == 0 || await WaitingWriteAsync(connection, handle, [second], ct).ConfigureAwait(false) == true);
            }

            return false;
        }).ConfigureAwait(false);

        long complete = outcome == OpOutcome.Unknown ? long.MaxValue : Tick();

        lock (gate)
            Transfers.Add(new BankTransfer(id, nodeIndex, Accounts[from], Accounts[to], amount, invoke, complete, outcome));
    }

    /// <summary>
    /// Does the work of <see cref="TransferAsync"/> as a client with pessimistic locks that wait on the server: it locks
    /// the account of the payer, reads it, holds the lock for <paramref name="holdMilliseconds"/> of simulated time, and
    /// then locks, reads and writes the other account. A transfer with an odd id reads the first account under a Shared
    /// lock and upgrades it. Its reads have no validation, so the locks alone keep the balances right. The first request
    /// of the transaction can go behind a request that waits, and the later ones cannot, because the transaction then
    /// holds a lock.
    /// </summary>
    public async Task LockingTransferAsync(int nodeIndex, int from, int to, long amount, int holdMilliseconds)
    {
        if (from == to)
            return;

        int id = NextId();
        long invoke = Tick();
        KeyValueIntentWait holdsNothing = new(TransferWaitMilliseconds, false);
        KeyValueIntentWait holdsLocks = new(TransferWaitMilliseconds, true);

        OpOutcome outcome = await InTransactionAsync(nodeIndex, "locking transfer", KeyValueTransactionLocking.Pessimistic, async (connection, handle, ct) =>
        {
            bool upgrades = id % 2 == 1;
            RangeLockMode first = upgrades ? RangeLockMode.Shared : RangeLockMode.Exclusive;

            if (!await AcquirePointRangeLockAsync(connection, handle, Accounts[from], first, ct, holdsNothing).ConfigureAwait(false))
                return false;

            (bool fromOk, string? fromText) = await TransactionalReadAsync(connection, handle, Accounts[from], ct).ConfigureAwait(false);
            if (!fromOk || fromText is null)
                return false;

            long fromBalance = long.Parse(fromText, CultureInfo.InvariantCulture);
            if (fromBalance < amount)
                return false;

            await HoldLocksAsync(nodeIndex, handle, [Accounts[from]], holdMilliseconds, ct).ConfigureAwait(false);

            if (upgrades && !await AcquirePointRangeLockAsync(connection, handle, Accounts[from], RangeLockMode.Exclusive, ct, holdsLocks).ConfigureAwait(false))
                return false;

            if (!await AcquirePointRangeLockAsync(connection, handle, Accounts[to], RangeLockMode.Exclusive, ct, holdsLocks).ConfigureAwait(false))
                return false;

            (bool toOk, string? toText) = await TransactionalReadAsync(connection, handle, Accounts[to], ct).ConfigureAwait(false);
            if (!toOk || toText is null)
                return false;

            long toBalance = long.Parse(toText, CultureInfo.InvariantCulture);

            return await TransactionalWriteAsync(connection, handle, Accounts[from], (fromBalance - amount).ToString(CultureInfo.InvariantCulture), ct).ConfigureAwait(false)
                   && await TransactionalWriteAsync(connection, handle, Accounts[to], (toBalance + amount).ToString(CultureInfo.InvariantCulture), ct).ConfigureAwait(false);
        }).ConfigureAwait(false);

        long complete = outcome == OpOutcome.Unknown ? long.MaxValue : Tick();

        lock (gate)
            Transfers.Add(new BankTransfer(id, nodeIndex, Accounts[from], Accounts[to], amount, invoke, complete, outcome));
    }

    /// <summary>Waits for some simulated time with locks on <paramref name="keys"/>, which <see cref="HeldRangeLocks"/>
    /// names meanwhile.</summary>
    private async Task HoldLocksAsync(int nodeIndex, TransactionHandle handle, IReadOnlyList<string> keys, int milliseconds, CancellationToken ct)
    {
        if (milliseconds <= 0)
            return;

        HeldRangeLock[] held = [.. keys.Select(key => new HeldRangeLock(handle.TransactionId, KeySpaceOf(key), key))];

        lock (gate)
            heldRangeLocks.AddRange(held);

        try
        {
            await Task.Delay(TimeSpan.FromMilliseconds(milliseconds), cluster.GetNode(nodeIndex).Clock.TimeProvider, ct).ConfigureAwait(false);
        }
        finally
        {
            // Before the next call of the transaction: that call or its failure can release a lock.
            lock (gate)
                heldRangeLocks.RemoveAll(held.Contains);
        }
    }

    private static KahunaSetKeyValueRequestItem WaitingItem(TransactionHandle handle, string key, long balance, long revision, bool holdsLocks) => new()
    {
        TransactionId = handle.TransactionId,
        Key = key,
        Value = Encode(balance.ToString(CultureInfo.InvariantCulture)),
        CompareRevision = revision,
        Flags = KeyValueFlags.SetIfEqualToRevision | KeyValueFlags.YieldToOlderReaders | KeyValueFlags.AbortWhenDoomed,
        Durability = KeyValueDurability.Persistent,
        IntentWaitMs = TransferWaitMilliseconds,
        IntentWaitHoldsLocks = holdsLocks
    };

    /// <summary>
    /// Sends one batch, again while every refusal in it is transient. True when it is staged, null when nothing is
    /// staged and an account changed since the client read it, and false when the transaction must roll back.
    /// </summary>
    private async Task<bool?> WaitingWriteAsync(
        SimulatedNodeConnection connection, TransactionHandle handle, List<KahunaSetKeyValueRequestItem> items, CancellationToken ct)
    {
        for (int attempt = 0; attempt < 3; attempt++)
        {
            List<KahunaSetKeyValueResponseItem> answers = await connection.CallAsync(
                nameof(IKahuna.LocateAndTrySetManyKeyValue),
                kahuna => kahuna.LocateAndTrySetManyKeyValue(items, ct, handle.CoordinatorKey, TransactionOperationId.NewRandom()),
                ct).ConfigureAwait(false);

            foreach (KahunaSetKeyValueResponseItem answer in answers)
            {
                if (answer.RecordAnchorKey is { } recordAnchorKey)
                    recordAnchors.TryAdd(handle.TransactionId, recordAnchorKey);
            }

            if (answers.Count == items.Count && answers.All(static answer => answer.Type == KeyValueResponseType.Set))
                return true;

            cluster.Record($"waiting write in {handle.TransactionId} answered {string.Join(", ", answers.Select(static answer => $"{answer.Key}: {answer.Type}"))}");

            if (answers.Any(static answer => answer.Type is KeyValueResponseType.Set or KeyValueResponseType.Aborted))
                return false;

            if (answers.Any(static answer => answer.Type == KeyValueResponseType.NotSet))
                return null;
        }

        return false;
    }

    private static async Task<(string? Value, long Revision)> CommittedReadAsync(SimulatedNodeConnection connection, string key, CancellationToken ct)
    {
        (KeyValueResponseType type, ReadOnlyKeyValueEntry? entry) = await connection.CallAsync(
            nameof(IKahuna.LocateAndTryGetValue),
            kahuna => kahuna.LocateAndTryGetValue(HLCTimestamp.Zero, key, -1, HLCTimestamp.Zero, KeyValueDurability.Persistent, ct),
            ct).ConfigureAwait(false);

        return type == KeyValueResponseType.Get ? (Decode(entry), entry!.Revision) : (null, -1);
    }

    /// <summary>
    /// Reads every account in one transaction. The read counts only when the transaction commits. True when it
    /// committed. The transaction waits <paramref name="holdMilliseconds"/> of simulated time after the first account,
    /// so a later writer of that account meets an older reader. With <paramref name="locks"/> it takes a Shared lock on each
    /// account before it reads it, with a wait on the server, and its reads have no validation.
    /// </summary>
    public async Task<bool> BankReadAsync(int nodeIndex, int holdMilliseconds = 0, bool locks = false)
    {
        int id = NextId();
        Dictionary<string, long> balances = new(StringComparer.Ordinal);
        KeyValueTransactionLocking locking = locks ? KeyValueTransactionLocking.Pessimistic : KeyValueTransactionLocking.Optimistic;

        OpOutcome outcome = await InTransactionAsync(nodeIndex, locks ? "locking bank read" : "bank read", locking, async (connection, handle, ct) =>
        {
            foreach (string account in Accounts)
            {
                if (locks && !await AcquirePointRangeLockAsync(
                        connection, handle, account, RangeLockMode.Shared, ct, new KeyValueIntentWait(TransferWaitMilliseconds, balances.Count > 0)).ConfigureAwait(false))
                    return false;

                (bool ok, string? text) = await TransactionalReadAsync(connection, handle, account, ct).ConfigureAwait(false);
                if (!ok)
                    return false;

                balances[account] = long.Parse(text ?? "0", CultureInfo.InvariantCulture);

                if (holdMilliseconds > 0 && balances.Count == 1)
                {
                    if (locks)
                        await HoldLocksAsync(nodeIndex, handle, [account], holdMilliseconds, ct).ConfigureAwait(false);
                    else
                        await Task.Delay(TimeSpan.FromMilliseconds(holdMilliseconds), cluster.GetNode(nodeIndex).Clock.TimeProvider, ct).ConfigureAwait(false);
                }
            }

            return true;
        }).ConfigureAwait(false);

        lock (gate)
            BankReads.Add(new BankRead(id, balances, outcome));

        if (outcome == OpOutcome.Ok)
            cluster.Record($"bank read through node {nodeIndex}: committed");

        return outcome == OpOutcome.Ok;
    }

    /// <summary>
    /// Writes <paramref name="value"/> to <paramref name="key"/> in one transaction, outside every workload. A test
    /// uses it to put the cluster in a state that a checker must reject.
    /// </summary>
    public Task<OpOutcome> OverwriteAsync(int nodeIndex, string key, string value) =>
        CommitWritesAsync(nodeIndex, [(key, value)], KeyValueTransactionLocking.Pessimistic);

    /// <summary>Writes one new value to every snapshot key in one transaction.</summary>
    public async Task SnapshotWriteAsync(int nodeIndex)
    {
        int id = NextId();
        string value = NextValue().ToString(CultureInfo.InvariantCulture);
        Dictionary<string, string?> writes = new(StringComparer.Ordinal);

        foreach (string key in SnapshotKeys)
            writes[key] = value;

        HLCTimestamp commit = default;

        OpOutcome outcome = await InTransactionAsync(nodeIndex, "snapshot write", KeyValueTransactionLocking.Pessimistic, async (connection, handle, ct) =>
        {
            foreach (string key in SnapshotKeys)
            {
                if (!await TransactionalWriteAsync(connection, handle, key, value, ct).ConfigureAwait(false))
                    return false;
            }

            return true;
        }, answer => commit = answer.CommitTimestamp).ConfigureAwait(false);

        lock (gate)
        {
            SnapshotWrites.Add(new SnapshotWrite(id, CommitOrder(commit), writes, outcome));

            if (outcome == OpOutcome.Ok && commit > latestSnapshotCommit)
                latestSnapshotCommit = commit;
        }
    }

    /// <summary>The commit order of an HLC commit timestamp as one number: physical milliseconds, then the counter.</summary>
    private static long CommitOrder(HLCTimestamp commit) => (commit.L << 20) | (commit.C & 0xFFFFF);

    /// <summary>Reads every snapshot key in one read-only transaction. The read counts only when it commits.</summary>
    public async Task SnapshotReadAsync(int nodeIndex)
    {
        int id = NextId();
        Dictionary<string, string?> values = new(StringComparer.Ordinal);

        OpOutcome outcome = await InTransactionAsync(nodeIndex, "snapshot read", KeyValueTransactionLocking.Optimistic, async (connection, handle, ct) =>
        {
            foreach (string key in SnapshotKeys)
            {
                (bool ok, string? text) = await TransactionalReadAsync(connection, handle, key, ct).ConfigureAwait(false);
                if (!ok)
                    return false;

                values[key] = text;
            }

            return true;
        }).ConfigureAwait(false);

        lock (gate)
            SnapshotReads.Add(new SnapshotRead(id, values, outcome));
    }

    /// <summary>
    /// Reads every snapshot key outside a transaction, at the commit timestamp of the latest snapshot write that
    /// committed. Two reads at one timestamp must agree. Does nothing before the first snapshot write commits.
    /// </summary>
    public async Task PinnedSnapshotReadAsync(int nodeIndex)
    {
        HLCTimestamp pin;

        lock (gate)
            pin = latestSnapshotCommit;

        SimulatedNodeConnection? connection = Through(nodeIndex);

        if (pin == HLCTimestamp.Zero || connection is null)
            return;

        int id = NextId();
        Dictionary<string, string?> values = new(StringComparer.Ordinal);
        OpOutcome outcome = OpOutcome.Ok;

        using CancellationTokenSource timeout = Timeout(nodeIndex);

        try
        {
            foreach (string key in SnapshotKeys)
            {
                (KeyValueResponseType type, ReadOnlyKeyValueEntry? entry) = await connection.CallAsync(
                    nameof(IKahuna.LocateAndTryGetValue),
                    kahuna => kahuna.LocateAndTryGetValue(
                        HLCTimestamp.Zero, key, -1, pin, KeyValueDurability.Persistent, timeout.Token),
                    timeout.Token).ConfigureAwait(false);

                if (type == KeyValueResponseType.Get)
                    values[key] = Decode(entry);
                else if (type == KeyValueResponseType.DoesNotExist)
                    values[key] = null;
                else
                    outcome = OpOutcome.Unknown;
            }
        }
        catch (Exception ex) when (ex is OperationCanceledException or KahunaServerException or ObjectDisposedException or InvalidOperationException)
        {
            outcome = OpOutcome.Unknown;
        }

        lock (gate)
            SnapshotReads.Add(new SnapshotRead(id, values, outcome, CommitOrder(pin)));
    }

    /// <summary>Asks for a lock. <see cref="LockOp.Invoke"/> and <see cref="LockOp.Complete"/> are simulated milliseconds.</summary>
    public async Task AcquireLockAsync(int nodeIndex, string resource, string owner, int leaseMilliseconds)
    {
        int id = NextId();
        long invokeOrder = Tick();
        long invoke = cluster.Clock.LogicalMilliseconds;
        OpOutcome outcome = OpOutcome.Unknown;
        long token = 0;

        SimulatedNodeConnection? connection = Through(nodeIndex);

        if (connection is null)
        {
            outcome = OpOutcome.Fail;
        }
        else
        {
            using CancellationTokenSource timeout = Timeout(nodeIndex);

            try
            {
                (LockResponseType type, long fencingToken) = await connection.CallAsync(
                    nameof(IKahuna.LocateAndTryLock),
                    kahuna => kahuna.LocateAndTryLock(
                        resource, Encode(owner), leaseMilliseconds, LockDurability.Persistent, timeout.Token),
                    timeout.Token).ConfigureAwait(false);

                outcome = type switch
                {
                    LockResponseType.Locked => OpOutcome.Ok,
                    LockResponseType.Busy or LockResponseType.InvalidInput or LockResponseType.Aborted => OpOutcome.Fail,
                    _ => OpOutcome.Unknown,
                };

                token = fencingToken;
            }
            catch (Exception ex) when (ex is OperationCanceledException or KahunaServerException or ObjectDisposedException or InvalidOperationException)
            {
                // The lock could be held or not.
            }
        }

        long complete = cluster.Clock.LogicalMilliseconds;
        long completeOrder = Tick();

        lock (gate)
            Locks.Add(new LockOp(id, resource, owner, LockOpKind.Acquire, invoke, complete, outcome, leaseMilliseconds, token, invokeOrder, completeOrder, nodeIndex));
    }

    /// <summary>Releases a lock.</summary>
    public async Task ReleaseLockAsync(int nodeIndex, string resource, string owner)
    {
        int id = NextId();
        long invokeOrder = Tick();
        long invoke = cluster.Clock.LogicalMilliseconds;
        OpOutcome outcome = OpOutcome.Unknown;

        SimulatedNodeConnection? connection = Through(nodeIndex);

        if (connection is not null)
        {
            using CancellationTokenSource timeout = Timeout(nodeIndex);

            try
            {
                LockResponseType type = await connection.CallAsync(
                    nameof(IKahuna.LocateAndTryUnlock),
                    kahuna => kahuna.LocateAndTryUnlock(resource, Encode(owner), LockDurability.Persistent, timeout.Token),
                    timeout.Token).ConfigureAwait(false);
                outcome = type == LockResponseType.Unlocked ? OpOutcome.Ok : OpOutcome.Unknown;
            }
            catch (Exception ex) when (ex is OperationCanceledException or KahunaServerException or ObjectDisposedException or InvalidOperationException)
            {
                // The release could have taken effect or not.
            }
        }

        long complete = cluster.Clock.LogicalMilliseconds;
        long completeOrder = Tick();

        lock (gate)
            Locks.Add(new LockOp(id, resource, owner, LockOpKind.Release, invoke, complete, outcome, InvokeOrder: invokeOrder, CompleteOrder: completeOrder, Node: nodeIndex));
    }

    /// <summary>Creates a sequence, and drives the run until the create answers.</summary>
    public async Task CreateSequenceAsync(string name, CancellationToken cancellationToken)
    {
        for (int attempt = 0; attempt < 20; attempt++)
        {
            (SequenceResponseType type, _) = await cluster.DriveAsync(
                cluster.GetNode(0).Node!.Kahuna.LocateAndCreateSequence(name, 1, 1, null, null, SequenceDurability.Persistent, cancellationToken),
                cancellationToken).ConfigureAwait(false);

            if (type is SequenceResponseType.Success or SequenceResponseType.AlreadyExists)
                return;

            await cluster.StepAsync(cancellationToken).ConfigureAwait(false);
        }

        throw new InvalidOperationException($"Sequence '{name}' was not created in 20 attempts.");
    }

    /// <summary>Takes the next value of a sequence.</summary>
    public async Task NextSequenceValueAsync(int nodeIndex, string name)
    {
        int id = NextId();
        long invoke = Tick();
        OpOutcome outcome = OpOutcome.Unknown;
        SequenceAllocation allocation = default;

        SimulatedNodeConnection? connection = Through(nodeIndex);

        if (connection is null)
        {
            outcome = OpOutcome.Fail;
        }
        else
        {
            using CancellationTokenSource timeout = Timeout(nodeIndex);

            try
            {
                (SequenceResponseType type, allocation) = await connection.CallAsync(
                    nameof(IKahuna.LocateAndNextSequenceValue),
                    kahuna => kahuna.LocateAndNextSequenceValue(
                        name, null, SequenceDurability.Persistent, timeout.Token),
                    timeout.Token).ConfigureAwait(false);

                if (type == SequenceResponseType.Success)
                    outcome = OpOutcome.Ok;
                else if (type is SequenceResponseType.NotFound or SequenceResponseType.InvalidInput or SequenceResponseType.MaxValueExceeded)
                {
                    outcome = OpOutcome.Fail;
                }
            }
            catch (Exception ex) when (ex is OperationCanceledException or KahunaServerException or ObjectDisposedException or InvalidOperationException)
            {
                // The value could have been taken or not.
            }
        }

        long complete = Tick();

        lock (gate)
            Sequences.Add(Allocated(id, nodeIndex, name, invoke, complete, outcome, requested: 1, allocation));
    }

    /// <summary>Reserves <paramref name="count"/> values of a sequence.</summary>
    public async Task ReserveSequenceRangeAsync(int nodeIndex, string name, int count)
    {
        int id = NextId();
        long invoke = Tick();
        OpOutcome outcome = OpOutcome.Unknown;
        SequenceAllocation allocation = default;

        SimulatedNodeConnection? connection = Through(nodeIndex);

        if (connection is null)
        {
            outcome = OpOutcome.Fail;
        }
        else
        {
            using CancellationTokenSource timeout = Timeout(nodeIndex);

            try
            {
                (SequenceResponseType type, allocation) = await connection.CallAsync(
                    nameof(IKahuna.LocateAndReserveSequenceRange),
                    kahuna => kahuna.LocateAndReserveSequenceRange(
                        name, count, null, SequenceDurability.Persistent, timeout.Token),
                    timeout.Token).ConfigureAwait(false);

                if (type == SequenceResponseType.Success)
                    outcome = OpOutcome.Ok;
                else if (type is SequenceResponseType.NotFound or SequenceResponseType.InvalidInput or SequenceResponseType.MaxValueExceeded)
                    outcome = OpOutcome.Fail;
            }
            catch (Exception ex) when (ex is OperationCanceledException or KahunaServerException or ObjectDisposedException or InvalidOperationException)
            {
                // The range could have been taken or not.
            }
        }

        long complete = Tick();

        lock (gate)
            Sequences.Add(Allocated(id, nodeIndex, name, invoke, complete, outcome, count, allocation));
    }

    /// <summary>One sequence call with its request and, when it succeeded, the whole allocation the server answered.</summary>
    private static SequenceOp Allocated(int id, int nodeIndex, string name, long invoke, long complete, OpOutcome outcome, int requested, SequenceAllocation allocation) =>
        outcome == OpOutcome.Ok
            ? new SequenceOp(id, nodeIndex, name, allocation.Start, invoke, complete, outcome, allocation.Count, requested, allocation.End)
            : new SequenceOp(id, nodeIndex, name, 0, invoke, complete, outcome, Requested: requested);

    /// <summary>Writes every pair in one transaction.</summary>
    private Task<OpOutcome> CommitWritesAsync(int nodeIndex, IReadOnlyList<(string Key, string Value)> writes, KeyValueTransactionLocking locking) =>
        InTransactionAsync(nodeIndex, "write", locking, async (connection, handle, ct) =>
        {
            foreach ((string key, string value) in writes)
            {
                if (!await TransactionalWriteAsync(connection, handle, key, value, ct).ConfigureAwait(false))
                    return false;
            }

            return true;
        });

    /// <summary>
    /// Runs <paramref name="body"/> in one transaction through a node, then commits when the body returns true and
    /// rolls back when it returns false. See the class summary for the outcomes. A transaction that does not commit
    /// writes the stage and the answer to the journal, under the name <paramref name="operation"/>.
    /// </summary>
    private async Task<OpOutcome> InTransactionAsync(
        int nodeIndex,
        string operation,
        KeyValueTransactionLocking locking,
        Func<SimulatedNodeConnection, TransactionHandle, CancellationToken, Task<bool>> body,
        Action<TransactionCommitAnswer>? onCommitted = null,
        string? coordinatorKey = null)
    {
        SimulatedNodeConnection? connection = Through(nodeIndex);

        if (connection is null)
            return OpOutcome.Fail;

        using CancellationTokenSource timeout = Timeout(nodeIndex);
        CancellationToken ct = timeout.Token;
        coordinatorKey ??= (operationCoordinatorKeys.Value ?? directCoordinatorKeys).Next();
        TransactionHandle handle;

        try
        {
            (KeyValueResponseType started, handle) = await connection.CallAsync(
                nameof(IKahuna.LocateAndStartTransaction),
                kahuna => kahuna.LocateAndStartTransaction(
                    new KeyValueTransactionOptions { CoordinatorKey = coordinatorKey, Locking = locking, Timeout = 5_000 }, ct),
                ct).ConfigureAwait(false);

            if (started != KeyValueResponseType.Set)
            {
                cluster.Record($"{operation} through node {nodeIndex}: start answered {started}");
                return OpOutcome.Fail;
            }
        }
        catch (Exception ex) when (ex is OperationCanceledException or KahunaServerException or ObjectDisposedException or InvalidOperationException)
        {
            cluster.Record($"{operation} through node {nodeIndex}: start threw {ex.GetType().Name}");
            return OpOutcome.Fail;
        }

        string name = $"{operation} {handle.TransactionId} through node {nodeIndex}";
        bool proceed;

        try
        {
            proceed = await body(connection, handle, ct).ConfigureAwait(false);

            // The read or the write that the server refused wrote its answer to the journal.
            if (!proceed)
                cluster.Record($"{name}: rolled back after a refused call");
        }
        catch (Exception ex) when (ex is OperationCanceledException or KahunaServerException or ObjectDisposedException or InvalidOperationException)
        {
            cluster.Record($"{name}: a call threw {ex.GetType().Name}");
            proceed = false;
        }

        if (recordAnchors.TryRemove(handle.TransactionId, out string? recordAnchorKey))
            handle = handle with { RecordAnchorKey = recordAnchorKey };

        if (!proceed)
        {
            await RollbackQuietlyAsync(connection, handle).ConfigureAwait(false);
            return OpOutcome.Fail;
        }

        if (await CommitOnceAsync(connection, handle, name, "commit", onCommitted, ct).ConfigureAwait(false) is { } outcome)
            return outcome;

        // The commit has no terminal outcome yet. A client session keeps the transaction open after such an answer:
        // its caller retries the commit with the same handle, and the disposal of the session rolls it back. A
        // client that sends nothing more leaves the claimed intents of the commit on its keys until the session
        // reaper ends the session.
        for (int attempt = 0; attempt < CommitRetries; attempt++)
        {
            using CancellationTokenSource retryTimeout = Timeout(nodeIndex);

            try
            {
                await Task.Delay(TimeSpan.FromMilliseconds(CommitRetryDelayMilliseconds << attempt), cluster.GetNode(nodeIndex).Clock.TimeProvider, retryTimeout.Token)
                    .ConfigureAwait(false);
            }
            catch (OperationCanceledException)
            {
                break;
            }

            if (await CommitOnceAsync(connection, handle, name, "commit retry", onCommitted, retryTimeout.Token).ConfigureAwait(false) is { } retried)
                return retried;
        }

        // The rollback answers RolledBack only after it fenced the commit with a durable abort, so the transaction
        // did not commit. A rollback that answers Committed carries no commit timestamp, so that outcome stays
        // unknown, as every other answer does. The rollback is sent again while it answers MustRetry, as often as
        // the commit.
        for (int attempt = 0; attempt <= CommitRetries; attempt++)
        {
            using CancellationTokenSource rollbackTimeout = Timeout(nodeIndex);
            KeyValueResponseType rolledBack;

            try
            {
                if (attempt > 0)
                    await Task.Delay(TimeSpan.FromMilliseconds(CommitRetryDelayMilliseconds << (attempt - 1)), cluster.GetNode(nodeIndex).Clock.TimeProvider, rollbackTimeout.Token)
                        .ConfigureAwait(false);

                rolledBack = await connection.CallAsync(
                    nameof(IKahuna.LocateAndRollbackTransaction),
                    kahuna => kahuna.LocateAndRollbackTransaction(handle, rollbackTimeout.Token),
                    rollbackTimeout.Token).ConfigureAwait(false);
            }
            catch (Exception ex) when (ex is OperationCanceledException or KahunaServerException or ObjectDisposedException or InvalidOperationException)
            {
                cluster.Record($"{name}: rollback after the commit threw {ex.GetType().Name}");
                return OpOutcome.Unknown;
            }

            cluster.Record($"{name}: rollback after the commit answered {rolledBack}");

            if (rolledBack != KeyValueResponseType.MustRetry)
                return rolledBack == KeyValueResponseType.RolledBack ? OpOutcome.Fail : OpOutcome.Unknown;
        }

        return OpOutcome.Unknown;
    }

    /// <summary>
    /// Sends one commit of <paramref name="handle"/>. Returns <see cref="OpOutcome.Ok"/> for <c>Committed</c> and
    /// <see cref="OpOutcome.Fail"/> for <c>Aborted</c>, and null for every other answer and for an exception: the
    /// transaction then has no terminal outcome yet.
    /// </summary>
    private async Task<OpOutcome?> CommitOnceAsync(
        SimulatedNodeConnection connection, TransactionHandle handle, string name, string stage, Action<TransactionCommitAnswer>? onCommitted, CancellationToken ct)
    {
        try
        {
            TransactionCommitAnswer answer = await connection.CallAsync(
                nameof(IKahuna.LocateAndCommitTransaction),
                kahuna => kahuna.LocateAndCommitTransaction(handle, ct),
                ct).ConfigureAwait(false);

            switch (answer.Type)
            {
                case KeyValueResponseType.Committed:
                    onCommitted?.Invoke(answer);
                    return OpOutcome.Ok;

                case KeyValueResponseType.Aborted:
                    cluster.Record($"{name}: {stage} answered Aborted ({answer.Refusal}: {answer.Reason})");
                    return OpOutcome.Fail;

                default:
                    cluster.Record($"{name}: {stage} answered {answer.Type} ({answer.Refusal}: {answer.Reason})");
                    return null;
            }
        }
        catch (Exception ex) when (ex is OperationCanceledException or KahunaServerException or ObjectDisposedException or InvalidOperationException)
        {
            cluster.Record($"{name}: {stage} threw {ex.GetType().Name}");
            return null;
        }
    }

    private async Task RollbackQuietlyAsync(SimulatedNodeConnection connection, TransactionHandle handle)
    {
        try
        {
            using CancellationTokenSource timeout = cluster.GetNode(0).Clock.CreateCancellationTokenSource(OperationTimeoutMilliseconds);
            await connection.CallAsync(
                nameof(IKahuna.LocateAndRollbackTransaction),
                kahuna => kahuna.LocateAndRollbackTransaction(handle, timeout.Token),
                timeout.Token).ConfigureAwait(false);
        }
        catch (Exception ex) when (ex is OperationCanceledException or KahunaServerException or ObjectDisposedException or InvalidOperationException)
        {
            // The transaction expires on its own.
        }
    }

    private async Task<(bool Ok, string? Value)> TransactionalReadAsync(SimulatedNodeConnection connection, TransactionHandle handle, string key, CancellationToken ct)
    {
        (KeyValueResponseType type, ReadOnlyKeyValueEntry? entry) = await connection.CallAsync(
            nameof(IKahuna.LocateAndTryGetValue),
            kahuna => kahuna.LocateAndTryGetValue(
                handle.TransactionId, key, -1, HLCTimestamp.Zero, KeyValueDurability.Persistent, ct, handle.CoordinatorKey,
                TransactionOperationId.NewRandom()),
            ct).ConfigureAwait(false);

        switch (type)
        {
            case KeyValueResponseType.Get:
                return (true, Decode(entry));

            case KeyValueResponseType.DoesNotExist:
                return (true, null);

            default:
                cluster.Record($"read of {key} in {handle.TransactionId} answered {type}");
                return (false, null);
        }
    }

    /// <summary>
    /// Asks the leader of <paramref name="partitionId"/> to hand its leadership to the node <paramref name="nodeIndex"/>,
    /// and writes the answer to the journal. Nothing happens when that node leads already or no node leads.
    /// </summary>
    public async Task TransferLeaderAsync(int nodeIndex, int partitionId)
    {
        KahunaSimulationNode target = cluster.GetNode(nodeIndex);
        int leader = await cluster.GetLeaderIndexAsync(partitionId).ConfigureAwait(false);

        if (leader < 0 || leader == nodeIndex || !target.IsRunning)
        {
            cluster.Record($"transfer leader of partition {partitionId} to node {nodeIndex}: skipped, leader {leader}");
            return;
        }

        KahunaSimulationNode from = cluster.GetNode(leader);
        string answer;

        using CancellationTokenSource timeout = Timeout(leader);

        try
        {
            answer = (await from.Raft!.TransferLeadershipAsync(partitionId, target.Endpoint, timeout.Token).ConfigureAwait(false)).ToString();
        }
        catch (Exception ex) when (ex is OperationCanceledException or ObjectDisposedException or InvalidOperationException or Kommander.RaftException)
        {
            answer = ex.GetType().Name;
        }

        cluster.Record($"transfer leader of partition {partitionId} from node {leader} to node {nodeIndex}: {answer}");
    }

    /// <summary>
    /// Splits the range of <paramref name="keySpace"/> that holds <paramref name="splitKey"/> at that key, through the
    /// node that leads the meta partition, and writes the answer to the journal. Nothing happens when no node leads it.
    /// </summary>
    public async Task SplitRangeAsync(string keySpace, string splitKey)
    {
        int leader = await cluster.GetLeaderIndexAsync(RangeMapStore.MetaPartitionId).ConfigureAwait(false);
        SimulatedNodeConnection? connection = leader < 0 ? null : Through(leader);
        string described = $"split {keySpace} at {splitKey}";

        if (connection is null)
        {
            cluster.Record(described + ": skipped, no leader of the meta partition");
            AddMove(MoveKind.Split, "NoLeader", false);
            return;
        }

        using CancellationTokenSource timeout = cluster.GetNode(leader).Clock.CreateCancellationTokenSource(RangeMoveTimeoutMilliseconds);

        try
        {
            KahunaSplitRangeResponse answer = await connection.CallAsync(
                nameof(IKahuna.SplitRangeAtKeyWithOutcomeAsync),
                kahuna => kahuna.SplitRangeAtKeyWithOutcomeAsync(keySpace, splitKey, timeout.Token),
                timeout.Token).ConfigureAwait(false);

            string partition = answer.Success ? $", partition {answer.NewPartitionId}, generation {answer.NewGeneration}" : "";
            string reason = answer.Reason is null ? "" : $" ({answer.Reason})";
            cluster.Record($"{described} through node {leader}: {answer.Status}{partition}{reason}");
            AddMove(MoveKind.Split, answer.Status, answer.Success);
        }
        catch (Exception ex) when (IsMoveFailure(ex))
        {
            cluster.Record($"{described} through node {leader}: {ex.GetType().Name}: {ex.Message}");
            AddMove(MoveKind.Split, ex.GetType().Name, false);
        }
    }

    /// <summary>
    /// Runs one merge pass on the node that leads the meta partition, with a size limit that every range meets, and
    /// writes the count of merges to the journal. The pass merges at most one pair of ranges of each key space.
    /// Nothing happens when no node leads the meta partition.
    /// </summary>
    public async Task MergeRangesAsync()
    {
        int leader = await cluster.GetLeaderIndexAsync(RangeMapStore.MetaPartitionId).ConfigureAwait(false);

        if (leader < 0 || Through(leader) is not { Kahuna: KahunaManager manager } connection)
        {
            cluster.Record("merge pass: skipped, no leader of the meta partition");
            AddMove(MoveKind.Merge, "NoLeader", false);
            return;
        }

        using CancellationTokenSource timeout = cluster.GetNode(leader).Clock.CreateCancellationTokenSource(RangeMoveTimeoutMilliseconds);

        // The ranges before the pass tell a pass that had no pair to merge from a pass whose merge was refused.
        int ranges = manager.KeyValues.RangeMapStore.Current.Descriptors.Count;

        try
        {
            int merges = await connection.CallAsync(
                "TriggerAutoMergeAsync", _ => manager.KeyValues.TriggerAutoMergeAsync(MergeAnySize, timeout.Token), timeout.Token).ConfigureAwait(false);
            cluster.Record($"merge pass through node {leader} over {ranges} range(s): {merges} merge(s)");
            AddMove(MoveKind.Merge, merges > 0 ? "Merged" : ranges < 2 ? "NoPair" : "NothingMerged", merges > 0);
        }
        catch (Exception ex) when (IsMoveFailure(ex))
        {
            cluster.Record($"merge pass through node {leader}: {ex.GetType().Name}: {ex.Message}");
            AddMove(MoveKind.Merge, ex.GetType().Name, false);
        }
    }

    /// <summary>
    /// Sets replication factor <paramref name="replicationFactor"/> on one data partition through the node that leads
    /// the meta partition, and writes the answer to the journal. The partition is the data partition at
    /// <paramref name="slot"/> modulo their count, in id order, in the map of that node. Nothing happens when no node
    /// leads the meta partition.
    /// </summary>
    public async Task TrimReplicasAsync(int slot, int replicationFactor)
    {
        int leader = await cluster.GetLeaderIndexAsync(RangeMapStore.MetaPartitionId).ConfigureAwait(false);
        RaftManager? raft = leader < 0 ? null : cluster.GetNode(leader).Raft;
        string described = $"replicas of slot {slot} to {replicationFactor}";

        if (raft is null)
        {
            cluster.Record(described + ": skipped, no leader of the meta partition");
            AddMove(MoveKind.TrimReplicas, "NoLeader", false);
            return;
        }

        int[] partitions = DataPartitions(raft);

        if (partitions.Length == 0)
        {
            cluster.Record(described + $": skipped, node {leader} holds no data partition");
            AddMove(MoveKind.TrimReplicas, "NoPartition", false);
            return;
        }

        int partitionId = partitions[slot % partitions.Length];

        lock (gate)
            trimmedPartitions[slot] = partitionId;

        await SetReplicationFactorAsync(MoveKind.TrimReplicas, leader, raft, partitionId, replicationFactor).ConfigureAwait(false);
    }

    /// <summary>
    /// Clears the replication factor that <see cref="TrimReplicasAsync"/> set through <paramref name="slot"/>, through
    /// the node that leads the meta partition. Nothing happens when the slot set none or no node leads the meta partition.
    /// </summary>
    public async Task RestoreReplicasAsync(int slot)
    {
        int partitionId;

        lock (gate)
        {
            if (!trimmedPartitions.Remove(slot, out partitionId))
            {
                cluster.Record($"restore replicas of slot {slot}: skipped, the slot set no replication factor");
                Moves.Add(new ClusterMove(MoveKind.RestoreReplicas, "NoTrim", false));
                return;
            }
        }

        int leader = await cluster.GetLeaderIndexAsync(RangeMapStore.MetaPartitionId).ConfigureAwait(false);
        RaftManager? raft = leader < 0 ? null : cluster.GetNode(leader).Raft;

        if (raft is null)
        {
            cluster.Record($"restore replicas of partition {partitionId}: skipped, no leader of the meta partition");
            AddMove(MoveKind.RestoreReplicas, "NoLeader", false);
            return;
        }

        await SetReplicationFactorAsync(MoveKind.RestoreReplicas, leader, raft, partitionId, 0).ConfigureAwait(false);
    }

    /// <summary>The partitions of the map of <paramref name="raft"/> that hold data and are active, in id order.</summary>
    public static int[] DataPartitions(IRaft raft)
    {
        List<int> partitions = [];

        foreach (RaftPartitionRange range in raft.GetPartitionMap())
        {
            if (range.PartitionId != RangeMapStore.MetaPartitionId && range.State == RaftPartitionState.Active)
                partitions.Add(range.PartitionId);
        }

        partitions.Sort();
        return partitions.ToArray();
    }

    private async Task SetReplicationFactorAsync(MoveKind kind, int leader, RaftManager raft, int partitionId, int replicationFactor)
    {
        string described = $"replication factor of partition {partitionId} to {replicationFactor} through node {leader}";
        using CancellationTokenSource timeout = cluster.GetNode(leader).Clock.CreateCancellationTokenSource(ReplicationFactorTimeoutMilliseconds);

        try
        {
            RaftPartitionLifecycleResult answer = await raft.SetReplicationFactorAsync(partitionId, replicationFactor, timeout.Token)
                .WaitAsync(timeout.Token).ConfigureAwait(false);
            cluster.Record($"{described}: {answer.Status}");
            AddMove(kind, answer.Status.ToString(), answer.Success);
        }
        catch (Exception ex) when (IsMoveFailure(ex))
        {
            cluster.Record($"{described}: {ex.GetType().Name}: {ex.Message}");
            AddMove(kind, ex.GetType().Name, false);
        }
    }

    private void AddMove(MoveKind kind, string answer, bool tookEffect)
    {
        lock (gate)
            Moves.Add(new ClusterMove(kind, answer, tookEffect));
    }

    /// <summary>
    /// An exception that a range move or a replication factor change can end with when its node crashes, loses its
    /// leadership or runs out of time. An exception that only a defect throws, such as a null reference, fails the run.
    /// <para>Each move call also stops waiting at its timeout, as a remote client stops at its deadline. The tasks of a
    /// crashed incarnation keep running in the process and can wait for an object that the crash disposed. A split and a
    /// merge pass go through <see cref="SimulatedNodeConnection"/>, so they also stop when their incarnation stops.</para>
    /// </summary>
    private static bool IsMoveFailure(Exception ex) =>
        ex is not (NullReferenceException or InvalidCastException or IndexOutOfRangeException or ArgumentException or KeyNotFoundException);

    /// <summary>
    /// Takes a snapshot hold through the node <paramref name="nodeIndex"/> at the commit time of the latest snapshot
    /// write, or at the wall time of the node before the first one. Answers the hold id, or null when the node refused.
    /// </summary>
    public async Task<string?> AcquireSnapshotHoldAsync(int nodeIndex, int leaseMilliseconds)
    {
        KahunaSimulationNode node = cluster.GetNode(nodeIndex);
        SimulatedNodeConnection? connection = Through(nodeIndex);

        if (connection is null)
            return null;

        HLCTimestamp pin;

        lock (gate)
            pin = latestSnapshotCommit;

        if (pin == HLCTimestamp.Zero)
            pin = new HLCTimestamp(0, node.Clock.UnixTimeMilliseconds, 0);

        using CancellationTokenSource timeout = Timeout(nodeIndex);
        string holder = "sim-holder-" + NextId().ToString(CultureInfo.InvariantCulture);

        try
        {
            (KeyValueResponseType type, string holdId, _) = await connection.CallAsync(
                nameof(IKahuna.LocateAndAcquireSnapshotHold),
                kahuna => kahuna.LocateAndAcquireSnapshotHold(holder, pin, leaseMilliseconds, timeout.Token),
                timeout.Token).ConfigureAwait(false);
            cluster.Record($"snapshot hold through node {nodeIndex} at {pin}: {type} {holdId}");
            return type == KeyValueResponseType.Set ? holdId : null;
        }
        catch (Exception ex) when (ex is OperationCanceledException or KahunaServerException or ObjectDisposedException or InvalidOperationException)
        {
            cluster.Record($"snapshot hold through node {nodeIndex}: {ex.GetType().Name}");
            return null;
        }
    }

    /// <summary>Releases the hold that <paramref name="hold"/> took, through the node <paramref name="nodeIndex"/>.</summary>
    public async Task ReleaseSnapshotHoldAsync(int nodeIndex, Task<string?> hold)
    {
        string? holdId = await hold.ConfigureAwait(false);
        SimulatedNodeConnection? connection = Through(nodeIndex);

        if (holdId is null || connection is null)
            return;

        using CancellationTokenSource timeout = Timeout(nodeIndex);

        try
        {
            KeyValueResponseType type = await connection.CallAsync(
                nameof(IKahuna.LocateAndReleaseSnapshotHold),
                kahuna => kahuna.LocateAndReleaseSnapshotHold(holdId, timeout.Token),
                timeout.Token).ConfigureAwait(false);
            cluster.Record($"release snapshot hold {holdId} through node {nodeIndex}: {type}");
        }
        catch (Exception ex) when (ex is OperationCanceledException or KahunaServerException or ObjectDisposedException or InvalidOperationException)
        {
            cluster.Record($"release snapshot hold {holdId} through node {nodeIndex}: {ex.GetType().Name}");
        }
    }

    private async Task<bool> TransactionalWriteAsync(SimulatedNodeConnection connection, TransactionHandle handle, string key, string value, CancellationToken ct)
    {
        KeyValueWriteAnswer answer = await connection.CallAsync(
            nameof(IKahuna.LocateAndTrySetKeyValue),
            kahuna => kahuna.LocateAndTrySetKeyValue(
                handle.TransactionId, key, Encode(value), null, -1, KeyValueFlags.Set, 0, KeyValueDurability.Persistent, ct, 0,
                handle.CoordinatorKey, TransactionOperationId.NewRandom()),
            ct).ConfigureAwait(false);

        if (answer.RecordAnchorKey is { } recordAnchorKey)
            recordAnchors.TryAdd(handle.TransactionId, recordAnchorKey);

        if (answer.Type == KeyValueResponseType.Set)
            return true;

        cluster.Record($"write of {key} in {handle.TransactionId} answered {answer.Type}");
        return false;
    }
}

internal enum MoveKind
{
    Split,
    Merge,
    TrimReplicas,
    RestoreReplicas,
}

/// <summary>
/// A range split, a merge pass or a replication factor change of a run: its answer, and whether it changed the range
/// map or the partition map.
/// </summary>
internal sealed record ClusterMove(MoveKind Kind, string Answer, bool TookEffect);
