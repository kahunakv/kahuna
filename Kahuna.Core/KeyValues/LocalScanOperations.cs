using Nixie;
using Nixie.Routers;

using Kommander;
using Kommander.Time;

using Kahuna.Utils;
using Kahuna.Server.KeyValues.Handlers;
using Kahuna.Server.KeyValues.Transactions;
using Kahuna.Server.KeyValues.Transactions.Data;
using Kahuna.Server.Time;
using Kahuna.Shared.KeyValue;

namespace Kahuna.Server.KeyValues;

/// <summary>
/// Prefix, bucket and range scans executed against this node's actors and, where the scan reaches past
/// what is resident, the backend.
///
/// Two properties of these scans are load-bearing and easy to lose. The union across actor instances is
/// a <b>newest-wins</b> merge on (revision, last-modified), not first-wins: a first-wins union resurrects
/// committed deletes carried by a lagging instance. And a refused page is not an empty page — the results
/// distinguish "scanned and found nothing" from "could not be scanned", which is what keeps a split or
/// merge from mistaking an in-flight write for an empty range.
/// </summary>
internal sealed class LocalScanOperations
{
    private const int MaxRetries = 3;

    /// <summary>
    /// How long the first page of a latest scan (<see cref="KeyValueReadMode.ScanSnapshot"/>) waits for the commits in
    /// progress on its rows before it answers <c>MustRetry</c>. It covers the latency of a slow commit. A longer wait
    /// means that the coordinator of the commit is lost, and the caller then decides whether to ask again.
    /// </summary>
    private const int ScanSnapshotWaitMs = 1_000;

    private readonly KeyValuesRuntime runtime;

    private readonly LocalKeyValueOperations localKeyValues;

    internal LocalScanOperations(KeyValuesRuntime runtime, LocalKeyValueOperations localKeyValues)
    {
        this.runtime = runtime;
        this.localKeyValues = localKeyValues;
    }

    // Aliases matching the field names the moved bodies use, so those bodies stay byte-for-byte as they were.
    private IRaft raft => runtime.Raft;

    private NodeClock clock => runtime.Configuration.Clock;

    private ILogger<IKahuna> logger => runtime.Logger;

    private KeyValueLocator locator => runtime.Locator;

    private PreparedIntentStore preparedIntentStore => runtime.PreparedIntentStore;

    private TransactionRecordStore transactionRecordStore => runtime.TransactionRecordStore;

    private Kahuna.Server.Persistence.Backend.IPersistenceBackend persistenceBackend => runtime.PersistenceBackend;

    private IReadOnlyList<IActorRef<KeyValueActor, KeyValueRequest, KeyValueResponse>> ephemeralInstances => runtime.Routers.EphemeralInstances;

    private IReadOnlyList<IActorRef<KeyValueActor, KeyValueRequest, KeyValueResponse>> persistentInstances => runtime.Routers.PersistentInstances;

    private KeyValueActorRing ephemeralKeyValuesRouter => runtime.Routers.Ephemeral;

    private KeyValueActorRing persistentKeyValuesRouter => runtime.Routers.Persistent;

    private Task<IReadOnlyDictionary<(HLCTimestamp TransactionId, long Epoch), TransactionDecision>?> TryRouteForeignScanDecisions(
        IReadOnlyList<PreparedIntent> windowIntents,
        HLCTimestamp scanTransactionId,
        CancellationToken cancellationToken) =>
        localKeyValues.TryRouteForeignScanDecisions(windowIntents, scanTransactionId, cancellationToken);

    private static ValueTask<KeyValueResponse?> AskKeyValueActor(
        KeyValueActorRing router,
        KeyValueRequest request) => KeyValueActorRouters.AskKeyValueActor(router, request);


    /// <summary>
    /// Scans all nodes in the cluster and returns key/value pairs by prefix 
    /// </summary>
    /// <param name="prefixKeyName"></param>
    /// <param name="durability"></param>
    /// <returns></returns>
    public Task<KeyValueGetByBucketResult> ScanAllByPrefix(string prefixKeyName, HLCTimestamp readTimestamp, KeyValueDurability durability, CancellationToken cancellationToken)
    {
        return locator.ScanAllByPrefix(prefixKeyName, readTimestamp, durability, cancellationToken);
    }

    /// <summary>
    /// Scans this node: its actors and, for persistent keys, its disk. An actor removes idle rows from memory, and it
    /// keeps only the last revisions of a row, so the rows in memory are not all the rows that this node holds.
    ///
    /// <para>When an actor or the disk refuses, its answer is the answer of the node. The rows of the others do not show
    /// that some are missing. This node can be behind the leader of a partition, so its rows can be stale.</para>
    /// </summary>
    /// <exception cref="KahunaServerException"></exception>
    public async Task<KeyValueGetByBucketResult> ScanByPrefix(string prefixKeyName, HLCTimestamp readTimestamp, KeyValueDurability durability, bool includeTombstones = false)
    {
        IReadOnlyList<IActorRef<KeyValueActor, KeyValueRequest, KeyValueResponse>> instances = durability switch
        {
            KeyValueDurability.Ephemeral => ephemeralInstances,
            KeyValueDurability.Persistent => persistentInstances,
            _ => throw new KahunaServerException("Unknown durability")
        };

        KeyValueRequest request = new(
            KeyValueRequestType.ScanByPrefix,
            HLCTimestamp.Zero,
            HLCTimestamp.Zero,
            prefixKeyName,
            null,
            null,
            -1,
            KeyValueFlags.None,
            0,
            HLCTimestamp.Zero,
            durability,
            0,
            0,
            default
        );

        request.ReadTimestamp = readTimestamp;

        // A deleted row in memory must hide an older copy of the row on disk, so the tombstones leave after the merge.
        request.IncludeTombstones = true;

        // The rows of a prefix can be on any actor.
        List<Task<KeyValueResponse?>> tasks = new(instances.Count);

        foreach (IActorRef<KeyValueActor, KeyValueRequest, KeyValueResponse> actor in instances)
            tasks.Add(actor.Ask(request));

        Dictionary<string, ReadOnlyKeyValueEntry> merged = new(StringComparer.Ordinal);

        foreach (KeyValueResponse? response in await Task.WhenAll(tasks))
        {
            if (response is not { Type: KeyValueResponseType.Get, Items: not null })
                return new(response?.Type ?? KeyValueResponseType.Errored, []);

            MergeNewest(merged, response.Items);
        }

        if (durability == KeyValueDurability.Persistent)
        {
            KeyValueGetByBucketResult disk = await ScanByPrefixFromDisk(prefixKeyName, readTimestamp, includeTombstones: true);

            if (disk.Type != KeyValueResponseType.Get)
                return disk;

            MergeNewest(merged, disk.Items);
        }

        return new(KeyValueResponseType.Get, RowsOf(merged, includeTombstones));
    }

    /// <summary>
    /// Adds <paramref name="items"/> to <paramref name="merged"/> and keeps the newest version of each key by revision
    /// and then by commit time. A source that is behind gives an older version of a key, or the row that a later commit
    /// deleted, so the first version that arrives is not the one to keep. Each source gives its tombstones for this.
    /// </summary>
    internal static void MergeNewest(Dictionary<string, ReadOnlyKeyValueEntry> merged, List<(string, ReadOnlyKeyValueEntry)> items)
    {
        foreach ((string key, ReadOnlyKeyValueEntry entry) in items)
        {
            if (merged.TryGetValue(key, out ReadOnlyKeyValueEntry? existing)
                && (existing.Revision > entry.Revision
                    || (existing.Revision == entry.Revision && existing.LastModified >= entry.LastModified)))
                continue;

            merged[key] = entry;
        }
    }

    /// <summary>The rows that <see cref="MergeNewest"/> kept, with or without the deleted ones.</summary>
    internal static List<(string, ReadOnlyKeyValueEntry)> RowsOf(Dictionary<string, ReadOnlyKeyValueEntry> merged, bool includeTombstones)
    {
        List<(string, ReadOnlyKeyValueEntry)> rows = new(merged.Count);

        foreach ((string key, ReadOnlyKeyValueEntry entry) in merged)
        {
            if (includeTombstones || entry.State != KeyValueState.Deleted)
                rows.Add((key, entry));
        }

        return rows;
    }

    /// <summary>
    /// Scans the current node and returns key/value pairs by prefix
    /// The returned values aren't consistent, they can contain stale data
    /// </summary>
    /// <param name="prefixKeyName"></param>    
    /// <returns></returns>
    /// <exception cref="KahunaServerException"></exception>
    public async Task<KeyValueGetByBucketResult> ScanByPrefixFromDisk(string prefixKeyName, HLCTimestamp readTimestamp, bool includeTombstones = false)
    {
        KeyValueRequest request = new(
            KeyValueRequestType.ScanByPrefixFromDisk,
            HLCTimestamp.Zero,
            HLCTimestamp.Zero,
            prefixKeyName,
            null,
            null,
            -1,
            KeyValueFlags.None,
            0,
            HLCTimestamp.Zero,
            KeyValueDurability.Persistent,
            0,
            0,
            default
        );

        request.ReadTimestamp = readTimestamp;
        request.IncludeTombstones = includeTombstones;

        KeyValueResponse? response = await AskKeyValueActor(persistentKeyValuesRouter, request);

        if (response is null)
            return new(KeyValueResponseType.Errored, []);
        
        if (response is { Type: KeyValueResponseType.Get, Items: not null })
            return new(response.Type, response.Items); 
        
        return new(response.Type, []);
    }

    /// <summary>
    /// Returns a consistent snapshot of key/value pairs that matches the specified prefix
    /// </summary>
    /// <param name="transactionId"></param>
    /// <param name="prefixKeyName"></param>
    /// <param name="durability"></param>
    /// <param name="cancellationToken">Ends a wait behind a write intent with an <see cref="OperationCanceledException"/>.</param>
    /// <returns></returns>
    public async Task<KeyValueGetByBucketResult> GetByBucket(
        HLCTimestamp transactionId,
        string prefixKeyName,
        HLCTimestamp readTimestamp,
        KeyValueDurability durability,
        CancellationToken cancellationToken = default)
    {
        KeyValueRequest request = KeyValueRequestPool.Rent(
            KeyValueRequestType.GetByBucket,
            transactionId,
            HLCTimestamp.Zero,
            prefixKeyName,
            null,
            null,
            -1,
            KeyValueFlags.None,
            0,
            HLCTimestamp.Zero,
            durability,
            0,
            0,
            default
        );

        request.ReadTimestamp = readTimestamp;

        try
        {
            int backoffMs = 1;
            long deadline = clock.TickCount64 + 16_500;
            bool attemptedRoutedResolve = false;

            while (true)
            {
                KeyValueResponse? response;

                if (durability == KeyValueDurability.Ephemeral)
                    response = await AskKeyValueActor(ephemeralKeyValuesRouter, request);
                else
                    response = await AskKeyValueActor(persistentKeyValuesRouter, request);

                if (response is null)
                    return new(KeyValueResponseType.Errored, []);

                if (response.Type != KeyValueResponseType.WaitingForReplication)
                {
                    // A bucket scan that retries only because it meets a committed-but-unsettled foreign intent
                    // whose canonical record lives on another partition would otherwise re-scan until settlement.
                    // Route those intents' decisions to their anchor leaders once, off the mailbox, and re-issue
                    // with the resolved set so the overlay serves them immediately. Persistent scans only; a
                    // genuinely undecided intent still stands at MustRetry.
                    if (durability != KeyValueDurability.Ephemeral
                        && !attemptedRoutedResolve
                        && response.Type == KeyValueResponseType.MustRetry)
                    {
                        attemptedRoutedResolve = true;

                        IReadOnlyDictionary<(HLCTimestamp TransactionId, long Epoch), TransactionDecision>? routed =
                            await TryRouteForeignScanDecisions(
                                preparedIntentStore.SnapshotPrefix(prefixKeyName), transactionId, cancellationToken);

                        if (routed is not null)
                        {
                            request.ForeignScanDecisions = routed;
                            continue;
                        }
                    }

                    if (response is { Type: KeyValueResponseType.Get, Items: not null })
                        return new(response.Type, response.Items);
                    return new(response.Type, []);
                }

                if (clock.TickCount64 >= deadline)
                    return new(KeyValueResponseType.MustRetry, []);

                Transactions.DurableTransactionMetrics.AddKvRetryWait("GetByBucket_6080");
                await clock.Delay(ReadWaitBackoff.Next(clock, ref backoffMs, deadline), cancellationToken);
            }
        }
        finally
        {
            KeyValueRequestPool.Return(request);
        }
    }

    /// <summary>
    /// Executes a bounded, cursor-paged range scan over keys starting with <paramref name="prefix"/>.
    ///
    /// <para>The first page of a latest scan (<see cref="KeyValueReadMode.ScanSnapshot"/>) waits at its timestamp, for
    /// at most <see cref="ScanSnapshotWaitMs"/>, while a commit in progress can be part of its rows. A commit that
    /// starts during the wait gets a later timestamp and does not extend it. A caller that asks again gets a new
    /// timestamp and meets the commits that started since, so a writer without a pause could refuse it every time.
    /// Every other page is tried <see cref="MaxRetries"/> times.</para>
    /// </summary>
    public async Task<KeyValueGetByRangeResult> GetByRange(
        HLCTimestamp transactionId,
        string prefix,
        string? startKey,
        bool startInclusive,
        string? endKey,
        bool endInclusive,
        int limit,
        HLCTimestamp readTimestamp,
        KeyValueDurability durability,
        KeyValueReadMode readMode = KeyValueReadMode.Default,
        CancellationToken cancellationToken = default)
    {
        KeyValueRequest request = KeyValueRequestPool.RentRange(
            transactionId,
            prefix,
            startKey,
            startInclusive,
            endKey,
            endInclusive,
            limit,
            readTimestamp,
            durability,
            default,
            readMode
        );

        bool attemptedRoutedResolve = false;

        // What the attempts this loop retried cost, and how many there were. The served page reports the sum
        // over all of its attempts, so the work a retried attempt did is not lost from the observation.
        KeyValueScanObservation retriedAttempts = default;
        int retries = 0;

        // What the last refused attempt waited for. The answer that ends the retries carries it to the caller.
        KeyValueScanBlocker? blocker = null;

        bool waitsAtSnapshot = readMode == KeyValueReadMode.ScanSnapshot;
        long waitDeadline = waitsAtSnapshot ? clock.TickCount64 + ScanSnapshotWaitMs : 0;
        int backoffMs = 1;

        try
        {
            LazyRetryDelays retryDelays = new(TimeSpan.FromMilliseconds(1), MaxRetries);
            for (int retryAttempt = 0; waitsAtSnapshot || retryAttempt < MaxRetries; retryAttempt++)
            {
                KeyValueResponse? response;

                if (durability == KeyValueDurability.Ephemeral)
                    response = await AskKeyValueActor(ephemeralKeyValuesRouter, request);
                else
                    response = await AskKeyValueActor(persistentKeyValuesRouter, request);

                if (response is null)
                    return new(KeyValueResponseType.Errored, [], null, false);

                if (response.RangeResult?.Blocker is { } blockedBy)
                {
                    blocker = blockedBy;
                    KeyValueScanMetrics.PageBlocked(blockedBy.Rule);
                }

                if (response.Type == KeyValueResponseType.WaitingForReplication)
                {
                    retriedAttempts = AddRetriedAttempt(retriedAttempts, response.RangeResult);
                    retries++;
                    Transactions.DurableTransactionMetrics.AddKvRetryWait("GetByRange_6135");

                    if (waitsAtSnapshot)
                    {
                        if (clock.TickCount64 >= waitDeadline)
                            break;

                        await clock.Delay(ReadWaitBackoff.Next(clock, ref backoffMs, waitDeadline), cancellationToken);
                    }
                    else if (retryDelays.TryNext(out TimeSpan delay))
                        await clock.Delay(delay, cancellationToken);

                    continue;
                }

                // A page that retries only because it meets a committed-but-unsettled foreign intent whose canonical
                // record lives on another partition would otherwise re-scan until settlement propagates. Route those
                // intents' decisions to their anchor leaders once, off the mailbox, and re-issue with the resolved
                // set so the overlay serves them immediately. Persistent scans only (ephemeral carry no durable
                // intents); a genuinely undecided intent still stands at MustRetry.
                if (durability != KeyValueDurability.Ephemeral
                    && !attemptedRoutedResolve
                    && (response.RangeResult?.Type ?? response.Type) == KeyValueResponseType.MustRetry)
                {
                    attemptedRoutedResolve = true;

                    (string rStart, bool rStartIncl, string? rEnd, bool rEndIncl) =
                        Handlers.TryGetByRangeHandler.ComputeBounds(request);

                    IReadOnlyDictionary<(HLCTimestamp TransactionId, long Epoch), TransactionDecision>? routed =
                        await TryRouteForeignScanDecisions(
                            preparedIntentStore.SnapshotScanWindow(rStart, rStartIncl, rEnd, rEndIncl),
                            transactionId, cancellationToken);

                    if (routed is not null)
                    {
                        retriedAttempts = AddRetriedAttempt(retriedAttempts, response.RangeResult);
                        retries++;
                        request.ForeignScanDecisions = routed;
                        continue;
                    }
                }

                if (waitsAtSnapshot
                    && response.RangeResult is { Type: KeyValueResponseType.MustRetry, Blocker: { } waitsFor }
                    && waitsFor.Rule != KeyValueScanBlockRule.ReadRefused
                    && clock.TickCount64 < waitDeadline)
                {
                    retriedAttempts = AddRetriedAttempt(retriedAttempts, response.RangeResult);
                    retries++;
                    Transactions.DurableTransactionMetrics.AddKvRetryWait("GetByRange_ScanSnapshot");

                    await clock.Delay(ReadWaitBackoff.Next(clock, ref backoffMs, waitDeadline), cancellationToken);

                    // A decision that the anchor did not have before the wait can be there now.
                    attemptedRoutedResolve = false;
                    continue;
                }

                if (response.RangeResult is { } served)
                {
                    // A served page with no observation stays unknown; the retried attempts cannot make it known.
                    if (retries > 0 && served.Observation is { } observation)
                        served.Observation = observation + (retriedAttempts with { PageRetries = retriedAttempts.PageRetries + retries });

                    return served;
                }

                return new(response.Type, [], null, false);
            }

            return new(KeyValueResponseType.MustRetry, [], null, false,
                retriedAttempts with { PageRetries = retriedAttempts.PageRetries + retries }, blocker);
        }
        finally
        {
            KeyValueRequestPool.Return(request);
        }
    }

    /// <summary>
    /// How long a batched range probe waits out a transient refusal of one of its Shared locks (an in-flight
    /// replication intent, or a durable intent whose decision is not known here) before it answers that seek
    /// <c>MustRetry</c>. The same bound a batched point probe applies to its locks.
    /// </summary>
    private const int ProbeLockWaitMs = 3_000;

    /// <summary>
    /// Reads many bounded seeks under <paramref name="prefix"/>, owned by this node, with one actor message per attempt
    /// (see <see cref="Handlers.TryProbeManyRangesHandler"/>). Returns one result per seek, in input order.
    ///
    /// <para>Retries are handled per seek with the rules of a single range page (<see cref="GetByRange"/>): a seek
    /// that answers <c>WaitingForReplication</c> is asked again, alone with the other waiting seeks, at most
    /// <see cref="MaxRetries"/> times in all; and a persistent seek that answers <c>MustRetry</c> because of foreign
    /// intents whose decisions live on other partitions has those decisions routed once, for all such seeks
    /// together, and is asked again with them. A Shared-lock wait stops the batch at that seek, so it and every seek
    /// after it are asked again, for at most <see cref="ProbeLockWaitMs"/>. What still waits then answers
    /// <c>MustRetry</c>.</para>
    ///
    /// <para>A seek's <see cref="KeyValueProbeRangeResult.Locked"/> stays set once any attempt reported it: the lock
    /// is session-owned until the transaction finalizes, and reporting it is what lets the caller release it.</para>
    ///
    /// <para>A cancelled <paramref name="cancellationToken"/> ends a wait with an
    /// <see cref="OperationCanceledException"/>. A lock that an earlier attempt took is then not reported and ends
    /// with its expiry, as it does when a forwarded probe is cancelled.</para>
    /// </summary>
    public async Task<KeyValueProbeRangeResult[]> TryProbeManyRanges(
        HLCTimestamp transactionId,
        HLCTimestamp readTimestamp,
        string prefix,
        IReadOnlyList<KeyValueProbeRange> seeks,
        KeyValueProbeLock lockMode,
        int expiresMs,
        KeyValueDurability durability,
        KeyValueReadMode readMode = KeyValueReadMode.Default,
        CancellationToken cancellationToken = default
    )
    {
        KeyValueProbeRangeResult[] results = new KeyValueProbeRangeResult[seeks.Count];

        if (seeks.Count == 0)
            return results;

        KeyValueActorRing router = durability == KeyValueDurability.Ephemeral ? ephemeralKeyValuesRouter : persistentKeyValuesRouter;

        long start = clock.TickCount64;
        int backoffMs = 1;
        int readAttempts = 0;
        bool routedAttempted = durability == KeyValueDurability.Ephemeral;

        IReadOnlyDictionary<(HLCTimestamp TransactionId, long Epoch), TransactionDecision>? routed = null;

        // Indexes (into seeks) still to ask, in input order. Null means every seek.
        List<int>? pending = null;

        while (true)
        {
            int count = pending?.Count ?? seeks.Count;
            KeyValueProbeRange[] batch = new KeyValueProbeRange[count];

            for (int j = 0; j < count; j++)
                batch[j] = seeks[pending is null ? j : pending[j]];

            KeyValueResponse? response = await AskProbeRanges(router, transactionId, readTimestamp, prefix, batch, routed, lockMode, expiresMs, durability, readMode);

            if (response?.ProbeRangeResults is not { } answers || answers.Length != count)
            {
                // Answered as a whole (refused, or no answer at all): every seek still pending takes that answer and
                // keeps the lock an earlier attempt reported.
                KeyValueResponseType whole = response is null
                    ? KeyValueResponseType.Errored
                    : response.ProbeRangeResults is null ? response.Type : KeyValueResponseType.Errored;

                for (int j = 0; j < count; j++)
                {
                    int index = pending is null ? j : pending[j];
                    results[index] = KeyValueProbeRangeResult.MustRetry with { Type = whole, Locked = results[index].Locked };
                }

                return results;
            }

            readAttempts++;

            List<int>? waiting = null;
            List<int>? undecided = null;
            bool lockWait = false;

            for (int j = 0; j < count; j++)
            {
                int index = pending is null ? j : pending[j];
                KeyValueProbeRangeResult answer = answers[j];
                results[index] = answer with { Locked = answer.Locked || results[index].Locked };

                if (answer.Type == KeyValueResponseType.WaitingForReplication)
                {
                    (waiting ??= []).Add(index);

                    // A lock wait stopped the batch here: the seeks after it were not asked and go round again too.
                    if (lockMode == KeyValueProbeLock.Shared && !answer.Locked)
                    {
                        lockWait = true;
                        for (int k = j + 1; k < count; k++)
                            waiting.Add(pending is null ? k : pending[k]);

                        break;
                    }

                    continue;
                }

                // A read that met undecided foreign intents. A seek after a lock refusal also answers MustRetry, but it
                // holds no lock in a locking probe, and the refusal stands for it.
                if (!routedAttempted && answer.Type == KeyValueResponseType.MustRetry
                    && (lockMode == KeyValueProbeLock.None || answer.Locked))
                    (undecided ??= []).Add(index);
            }

            bool retryNow = false;

            if (undecided is not null)
            {
                routedAttempted = true;

                List<PreparedIntent> windowIntents = [];
                foreach (int index in undecided)
                {
                    KeyValueProbeRange seek = seeks[index];
                    (string rStart, bool rStartIncl, string? rEnd, bool rEndIncl) =
                        Handlers.TryGetByRangeHandler.ComputeBounds(prefix, seek.StartKey, seek.StartInclusive, seek.EndKey, seek.EndInclusive);

                    windowIntents.AddRange(preparedIntentStore.SnapshotScanWindow(rStart, rStartIncl, rEnd, rEndIncl));
                }

                routed = await TryRouteForeignScanDecisions(windowIntents, transactionId, cancellationToken);

                if (routed is not null)
                {
                    (waiting ??= []).AddRange(undecided);
                    retryNow = true;
                }
            }

            if (waiting is null)
                return results;

            bool outOfBudget = lockWait
                ? clock.TickCount64 - start >= ProbeLockWaitMs
                : readAttempts >= MaxRetries && !retryNow;

            if (outOfBudget)
            {
                // The seeks still waiting answer MustRetry, as a single page or acquire does when it gives up.
                foreach (int index in waiting)
                    results[index] = KeyValueProbeRangeResult.MustRetry with { Locked = results[index].Locked };

                return results;
            }

            // Ask again in input order, which is also the order the seeks take their locks in.
            waiting.Sort();
            pending = waiting;

            if (retryNow)
                continue;

            Transactions.DurableTransactionMetrics.AddKvRetryWait("TryProbeManyRanges");
            await clock.Delay(lockWait
                ? ReadWaitBackoff.Next(clock, ref backoffMs, start + ProbeLockWaitMs)
                : ReadWaitBackoff.Next(ref backoffMs), cancellationToken);
        }
    }

    private static async Task<KeyValueResponse?> AskProbeRanges(
        KeyValueActorRing router,
        HLCTimestamp transactionId,
        HLCTimestamp readTimestamp,
        string prefix,
        KeyValueProbeRange[] seeks,
        IReadOnlyDictionary<(HLCTimestamp TransactionId, long Epoch), TransactionDecision>? routed,
        KeyValueProbeLock lockMode,
        int expiresMs,
        KeyValueDurability durability,
        KeyValueReadMode readMode)
    {
        // The prefix routes the request: it hashes to the actor that owns its key space.
        KeyValueRequest request = KeyValueRequestPool.Rent(
            KeyValueRequestType.TryProbeManyRanges, transactionId, HLCTimestamp.Zero, prefix, null, null, -1,
            KeyValueFlags.None, expiresMs, HLCTimestamp.Zero, durability, 0, 0, default);

        request.ReadTimestamp = readTimestamp;
        request.ReadMode = readMode;
        request.ProbeRanges = seeks;
        request.ProbeLock = lockMode;
        request.ForeignScanDecisions = routed;

        try
        {
            return await AskKeyValueActor(router, request);
        }
        finally
        {
            KeyValueRequestPool.Return(request);
        }
    }

    /// <summary>
    /// Adds a retried attempt's cost to <paramref name="sum"/>. An attempt that carries no observation (it was
    /// refused before a handler walked anything) adds nothing.
    /// </summary>
    private static KeyValueScanObservation AddRetriedAttempt(KeyValueScanObservation sum, KeyValueGetByRangeResult? attempt) =>
        attempt?.Observation is { } observation ? sum + observation : sum;
}
