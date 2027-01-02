using Kommander;
using Kommander.Time;

using Kahuna.Server.KeyValues.Ranges;
using Kahuna.Shared.KeyValue;

namespace Kahuna.Server.KeyValues;

/// <summary>
/// Answers reads at a past timestamp from the state of this node when it hosts the partition of the keys and does not
/// lead it. The closed timestamp of the partition (see <see cref="ReplicaClosedTimestamps"/>) proves that the state
/// holds every commit the read can see, so no other node is asked. Exists only while follower reads are on.
///
/// <para><b>Which reads.</b> A persistent read with a read timestamp, no transaction, no lock and no named revision, in
/// a key space that is routed by hash. A key space that is routed by key range is left to the leader: the range map of
/// a follower can be behind a split or a merge, and the closed timestamp of the partition that the map names says
/// nothing about writes on the partition that has the keys now.</para>
///
/// <para><b>At once or not at all.</b> The caller asks here after its leadership check failed and before it forwards the
/// read. A read is asked of the owning actor once. Any answer but a value or its absence (a flush still queued, history
/// this node does not hold, a full inbox) means not served, and the caller forwards the read as it does without this
/// class. A wait here could only delay an answer that the leader has.</para>
///
/// <para><b>Validity.</b> The closed timestamp and the generation of the partition are taken before the read. After it,
/// the generation must be the same and the partition must still be one this class may serve. An install or a purge that
/// started in between raised the generation before it removed the first row, so a result read from a half-replaced state
/// is always dropped.</para>
/// </summary>
internal sealed class ReplicaSnapshotReads
{
    private readonly KeyValuesRuntime runtime;

    private readonly LocatorRouting routing;

    private readonly ReplicaClosedTimestamps closed;

    private readonly PublishedHeadReader publishedHeads;

    // Per node, next to the counters of the process: several nodes can run in one process.
    private readonly long[] served = new long[Enum.GetValues<ReplicaReadKind>().Length];

    private readonly long[] declined = new long[Enum.GetValues<ReplicaReadDecline>().Length];

    internal ReplicaSnapshotReads(KeyValuesRuntime runtime, LocatorRouting routing, ReplicaClosedTimestamps closed, PublishedHeadReader publishedHeads)
    {
        this.runtime = runtime;
        this.routing = routing;
        this.closed = closed;
        this.publishedHeads = publishedHeads;
    }

    private IRaft raft => runtime.Raft;

    private KeyValueActorRing persistentRing => runtime.Routers.Persistent;

    /// <summary>How many reads of <paramref name="kind"/> this node answered as a replica. Diagnostic/test access.</summary>
    internal long ServedCount(ReplicaReadKind kind) => Interlocked.Read(ref served[(int)kind]);

    /// <summary>How many reads this node left to the leader for <paramref name="reason"/>. Diagnostic/test access.</summary>
    internal long DeclinedCount(ReplicaReadDecline reason) => Interlocked.Read(ref declined[(int)reason]);

    /// <summary>Whether a read has the shape that a replica can serve. A scan that reads at the timestamp of its first
    /// page waits for the commits in progress, which only the leader knows.</summary>
    public static bool IsReplicaRead(HLCTimestamp transactionId, HLCTimestamp readTimestamp, KeyValueDurability durability, KeyValueReadMode readMode = KeyValueReadMode.Default) =>
        durability == KeyValueDurability.Persistent
        && transactionId == HLCTimestamp.Zero
        && !readTimestamp.IsNull()
        && readMode != KeyValueReadMode.ScanSnapshot;

    // ── point reads ──────────────────────────────────────────────────────────────

    /// <summary>Reads the value of <paramref name="key"/> at <paramref name="readTimestamp"/>.</summary>
    public ValueTask<(bool Served, KeyValueResponseType Type, ReadOnlyKeyValueEntry? Entry)> TryGet(int partitionId, string key, HLCTimestamp readTimestamp) =>
        TryReadKey(ReplicaReadKind.Get, KeyValueRequestType.TryGet, partitionId, key, readTimestamp);

    /// <summary>Asks whether <paramref name="key"/> exists at <paramref name="readTimestamp"/>.</summary>
    public ValueTask<(bool Served, KeyValueResponseType Type, ReadOnlyKeyValueEntry? Entry)> TryExists(int partitionId, string key, HLCTimestamp readTimestamp) =>
        TryReadKey(ReplicaReadKind.Exists, KeyValueRequestType.TryExists, partitionId, key, readTimestamp);

    private async ValueTask<(bool Served, KeyValueResponseType Type, ReadOnlyKeyValueEntry? Entry)> TryReadKey(
        ReplicaReadKind kind, KeyValueRequestType requestType, int partitionId, string key, HLCTimestamp readTimestamp)
    {
        if (IsKeyRangeKey(key))
        {
            Decline(ReplicaReadDecline.KeyRange);
            return default;
        }

        if (!TryAdmit(partitionId, readTimestamp, out long generation))
            return default;

        (KeyValueResponseType type, ReadOnlyKeyValueEntry? entry) = await ReadKey(requestType, key, readTimestamp).ConfigureAwait(false);

        if (!IsAnswer(type))
        {
            Decline(ReplicaReadDecline.Unanswered);
            return default;
        }

        if (!IsStillServed(partitionId, generation) || IsKeyRangeKey(key))
        {
            Decline(ReplicaReadDecline.Discarded);
            return default;
        }

        Count(kind);
        return (true, type, entry);
    }

    /// <summary>
    /// Reads those of <paramref name="keys"/> whose partition this node hosts and does not lead. Returns the answers in
    /// input order, and the keys that are left for the leaders. The answers are null when no key was served, and the rest
    /// is null when every key was. The keys of one partition are served all or not at all, so a batch that lives on one
    /// partition is always answered by one node.
    /// </summary>
    public async Task<(List<(KeyValueResponseType, string, KeyValueDurability, ReadOnlyKeyValueEntry?)>? Served, List<(string key, long revision, KeyValueDurability durability)>? Remaining)> TryReadMany(
        ReplicaReadKind kind, List<(string key, long revision, KeyValueDurability durability)> keys, HLCTimestamp readTimestamp)
    {
        if (!raft.Joined)
            return (null, keys);

        Dictionary<int, List<int>>? groups = null;
        int lastPartition = -1;
        bool lastIsLed = false;

        for (int i = 0; i < keys.Count; i++)
        {
            (string key, long revision, KeyValueDurability durability) = keys[i];

            // The caller refuses the whole batch for an empty key.
            if (string.IsNullOrEmpty(key))
                return (null, keys);

            if (revision != -1 || durability != KeyValueDurability.Persistent || IsKeyRangeKey(key))
                continue;

            int partitionId = routing.RouteKey(key);

            if (partitionId != lastPartition)
            {
                lastPartition = partitionId;
                lastIsLed = await routing.AmILeaderQuickIfHosted(partitionId).ConfigureAwait(false);
            }

            if (lastIsLed)
                continue;

            groups ??= [];
            if (groups.TryGetValue(partitionId, out List<int>? positions))
                positions.Add(i);
            else
                groups[partitionId] = [i];
        }

        if (groups is null)
            return (null, keys);

        (KeyValueResponseType Type, ReadOnlyKeyValueEntry? Entry)[] answers = new (KeyValueResponseType, ReadOnlyKeyValueEntry?)[keys.Count];
        bool[] answered = new bool[keys.Count];
        int answeredCount = 0;

        foreach ((int partitionId, List<int> positions) in groups)
        {
            if (!await TryReadGroup(kind, partitionId, keys, positions, readTimestamp, answers).ConfigureAwait(false))
                continue;

            foreach (int position in positions)
                answered[position] = true;

            answeredCount += positions.Count;
        }

        if (answeredCount == 0)
            return (null, keys);

        List<(KeyValueResponseType, string, KeyValueDurability, ReadOnlyKeyValueEntry?)> results = new(keys.Count);
        List<(string key, long revision, KeyValueDurability durability)>? rest = answeredCount == keys.Count ? null : new(keys.Count - answeredCount);

        for (int i = 0; i < keys.Count; i++)
        {
            if (answered[i])
                results.Add((answers[i].Type, keys[i].key, keys[i].durability, answers[i].Entry));
            else
                rest!.Add(keys[i]);
        }

        return (results, rest);
    }

    private async Task<bool> TryReadGroup(
        ReplicaReadKind kind,
        int partitionId,
        List<(string key, long revision, KeyValueDurability durability)> keys,
        List<int> positions,
        HLCTimestamp readTimestamp,
        (KeyValueResponseType Type, ReadOnlyKeyValueEntry? Entry)[] answers)
    {
        if (!TryAdmit(partitionId, readTimestamp, out long generation))
            return false;

        KeyValueRequestType requestType = kind == ReplicaReadKind.ExistsMany ? KeyValueRequestType.TryExists : KeyValueRequestType.TryGet;

        // Every read starts before any is awaited, so the actors work on them together.
        Task<(KeyValueResponseType Type, ReadOnlyKeyValueEntry? Entry)>[] reads = new Task<(KeyValueResponseType, ReadOnlyKeyValueEntry?)>[positions.Count];
        for (int j = 0; j < reads.Length; j++)
            reads[j] = ReadKey(requestType, keys[positions[j]].key, readTimestamp).AsTask();

        bool complete = true;

        for (int j = 0; j < reads.Length; j++)
        {
            (KeyValueResponseType Type, ReadOnlyKeyValueEntry? Entry) answer = await reads[j].ConfigureAwait(false);
            answers[positions[j]] = answer;
            complete &= IsAnswer(answer.Type);
        }

        if (!complete)
            return Decline(ReplicaReadDecline.Unanswered);

        bool stillServed = IsStillServed(partitionId, generation);
        for (int j = 0; stillServed && j < positions.Count; j++)
            stillServed = !IsKeyRangeKey(keys[positions[j]].key);

        if (!stillServed)
            return Decline(ReplicaReadDecline.Discarded);

        Count(kind);
        return true;
    }

    // ── scans ────────────────────────────────────────────────────────────────────

    /// <summary>Reads every key under <paramref name="prefix"/> at <paramref name="readTimestamp"/>, or null when this
    /// node did not serve the scan.</summary>
    public async Task<KeyValueGetByBucketResult?> TryGetByBucket(int partitionId, string prefix, HLCTimestamp readTimestamp)
    {
        if (!TryAdmitPrefix(partitionId, prefix, readTimestamp, out long generation))
            return null;

        KeyValueRequest request = KeyValueRequestPool.Rent(
            KeyValueRequestType.GetByBucket, HLCTimestamp.Zero, HLCTimestamp.Zero, prefix, null, null, -1,
            KeyValueFlags.None, 0, HLCTimestamp.Zero, KeyValueDurability.Persistent, 0, 0, default);

        request.ReadTimestamp = readTimestamp;

        KeyValueResponse? response = await AskOnce(request).ConfigureAwait(false);

        if (!IsPrefixAnswerValid(partitionId, prefix, generation, response is { Type: KeyValueResponseType.Get, Items: not null }))
            return null;

        Count(ReplicaReadKind.Bucket);
        return new(KeyValueResponseType.Get, response!.Items!);
    }

    /// <summary>Reads one page of a range scan at <paramref name="readTimestamp"/>, or null when this node did not serve
    /// the page.</summary>
    public async Task<KeyValueGetByRangeResult?> TryGetByRange(
        int partitionId,
        string prefix,
        string? startKey,
        bool startInclusive,
        string? endKey,
        bool endInclusive,
        int limit,
        HLCTimestamp readTimestamp,
        KeyValueReadMode readMode)
    {
        if (!TryAdmitPrefix(partitionId, prefix, readTimestamp, out long generation))
            return null;

        KeyValueRequest request = KeyValueRequestPool.RentRange(
            HLCTimestamp.Zero, prefix, startKey, startInclusive, endKey, endInclusive, limit, readTimestamp,
            KeyValueDurability.Persistent, default, readMode);

        KeyValueResponse? response = await AskOnce(request).ConfigureAwait(false);
        KeyValueGetByRangeResult? page = response?.RangeResult;

        if (!IsPrefixAnswerValid(partitionId, prefix, generation, page is { Type: KeyValueResponseType.Get }))
            return null;

        Count(ReplicaReadKind.Range);
        return page;
    }

    // ── batched probes ───────────────────────────────────────────────────────────

    /// <summary>Reads many keys of one key space at <paramref name="readTimestamp"/>, one answer per key in input order,
    /// or null when this node did not serve the probe.</summary>
    public async Task<KeyValueProbeResult[]?> TryProbeMany(int partitionId, string[] keys, HLCTimestamp readTimestamp, KeyValueReadMode readMode)
    {
        if (IsKeyRangeKey(keys[0]))
        {
            Decline(ReplicaReadDecline.KeyRange);
            return null;
        }

        if (!TryAdmit(partitionId, readTimestamp, out long generation))
            return null;

        KeyValueProbeResult[]? answers = ProbePublishedHeads(keys, readTimestamp);

        if (answers is null)
        {
            // The first key routes the request: every key of a key space hashes to the same actor.
            KeyValueRequest request = KeyValueRequestPool.Rent(
                KeyValueRequestType.TryProbeMany, HLCTimestamp.Zero, HLCTimestamp.Zero, keys[0], null, null, -1,
                KeyValueFlags.None, 0, HLCTimestamp.Zero, KeyValueDurability.Persistent, 0, 0, default);

            request.ReadTimestamp = readTimestamp;
            request.ReadMode = readMode;
            request.ProbeKeys = keys;
            request.ProbeLock = KeyValueProbeLock.None;

            answers = (await AskOnce(request).ConfigureAwait(false))?.ProbeResults;
        }

        bool complete = answers is not null && answers.Length == keys.Length;
        for (int i = 0; complete && i < answers!.Length; i++)
            complete = IsAnswer(answers[i].Type);

        if (!complete)
        {
            Decline(ReplicaReadDecline.Unanswered);
            return null;
        }

        if (!IsStillServed(partitionId, generation) || IsKeyRangeKey(keys[0]))
        {
            Decline(ReplicaReadDecline.Discarded);
            return null;
        }

        Count(ReplicaReadKind.ProbeMany);
        return answers;
    }

    /// <summary>Reads many bounded seeks under <paramref name="prefix"/> at <paramref name="readTimestamp"/>, one answer
    /// per seek in input order, or null when this node did not serve the probe.</summary>
    public async Task<KeyValueProbeRangeResult[]?> TryProbeManyRanges(
        int partitionId, string prefix, KeyValueProbeRange[] seeks, HLCTimestamp readTimestamp, KeyValueReadMode readMode)
    {
        if (!TryAdmitPrefix(partitionId, prefix, readTimestamp, out long generation))
            return null;

        KeyValueRequest request = KeyValueRequestPool.Rent(
            KeyValueRequestType.TryProbeManyRanges, HLCTimestamp.Zero, HLCTimestamp.Zero, prefix, null, null, -1,
            KeyValueFlags.None, 0, HLCTimestamp.Zero, KeyValueDurability.Persistent, 0, 0, default);

        request.ReadTimestamp = readTimestamp;
        request.ReadMode = readMode;
        request.ProbeRanges = seeks;
        request.ProbeLock = KeyValueProbeLock.None;

        KeyValueProbeRangeResult[]? answers = (await AskOnce(request).ConfigureAwait(false))?.ProbeRangeResults;

        bool complete = answers is not null && answers.Length == seeks.Length;
        for (int i = 0; complete && i < answers!.Length; i++)
            complete = answers[i].Type == KeyValueResponseType.Get;

        if (!IsPrefixAnswerValid(partitionId, prefix, generation, complete))
            return null;

        Count(ReplicaReadKind.ProbeManyRanges);
        return answers;
    }

    // Answers the whole probe from the published head records, or null when one key has none that can answer.
    private KeyValueProbeResult[]? ProbePublishedHeads(string[] keys, HLCTimestamp readTimestamp)
    {
        KeyValueProbeResult[]? answers = null;

        for (int i = 0; i < keys.Length; i++)
        {
            if (!TryReadPublishedHead(keys[i], readTimestamp, out ReadOnlyKeyValueEntry? entry))
                return null;

            answers ??= new KeyValueProbeResult[keys.Length];
            answers[i] = new KeyValueProbeResult(KeyValueResponseType.Get, entry, HLCTimestamp.Zero, false);
        }

        return answers;
    }

    // ── one local read ───────────────────────────────────────────────────────────

    /// <summary>
    /// One attempt at one key. The published head record is as safe here as on the leader: the apply of a commit notes
    /// it as pending for the key before the closed timestamp moves over it, and a record that has a newer pending apply
    /// answers nothing.
    /// </summary>
    private async ValueTask<(KeyValueResponseType Type, ReadOnlyKeyValueEntry? Entry)> ReadKey(KeyValueRequestType requestType, string key, HLCTimestamp readTimestamp)
    {
        if (requestType == KeyValueRequestType.TryGet && TryReadPublishedHead(key, readTimestamp, out ReadOnlyKeyValueEntry? published))
            return (KeyValueResponseType.Get, published);

        KeyValueRequest request = KeyValueRequestPool.Rent(
            requestType, HLCTimestamp.Zero, HLCTimestamp.Zero, key, null, null, -1,
            KeyValueFlags.None, 0, HLCTimestamp.Zero, KeyValueDurability.Persistent, 0, 0, default);

        request.ReadTimestamp = readTimestamp;

        KeyValueResponse? response = await AskOnce(request).ConfigureAwait(false);

        return response is null ? (KeyValueResponseType.Errored, null) : (response.Type, response.Entry);
    }

    private bool TryReadPublishedHead(string key, HLCTimestamp readTimestamp, out ReadOnlyKeyValueEntry? entry) =>
        publishedHeads.TryRead(HLCTimestamp.Zero, key, -1, readTimestamp, KeyValueDurability.Persistent, KeyValueReadMode.Default, out entry);

    private async ValueTask<KeyValueResponse?> AskOnce(KeyValueRequest request)
    {
        try
        {
            return await KeyValueActorRouters.AskKeyValueActor(persistentRing, request).ConfigureAwait(false);
        }
        finally
        {
            KeyValueRequestPool.Return(request);
        }
    }

    private static bool IsAnswer(KeyValueResponseType type) =>
        type is KeyValueResponseType.Get or KeyValueResponseType.Exists or KeyValueResponseType.DoesNotExist;

    // ── eligibility ──────────────────────────────────────────────────────────────

    /// <summary>The newest time, in physical milliseconds, at which this node may answer a read of
    /// <paramref name="partitionId"/> now, or zero when it may answer none. It is a question and no read, so it counts
    /// nothing as declined.</summary>
    internal long ServesThroughMs(int partitionId) =>
        Obstacle(partitionId) is null ? closed.Read(partitionId).ClosedMs : 0;

    /// <summary>Why this node may answer no read of <paramref name="partitionId"/> now, whatever its timestamp, or null
    /// when its closed timestamp decides.</summary>
    private ReplicaReadDecline? Obstacle(int partitionId)
    {
        if (runtime.Shutdown.IsCancellationRequested)
            return ReplicaReadDecline.Stopping;

        if (!raft.HostsPartition(partitionId))
            return ReplicaReadDecline.NotHosted;

        if (runtime.DivergenceContainment.IsGated(partitionId))
            return ReplicaReadDecline.Gated;

        return runtime.RangeSealGate.MayRefuse(partitionId) ? ReplicaReadDecline.Sealed : null;
    }

    /// <summary>Whether this node may answer a read of <paramref name="partitionId"/> at <paramref name="readTimestamp"/>
    /// now. The caller passes <paramref name="generation"/> to <see cref="IsStillServed"/> after the read.</summary>
    private bool TryAdmit(int partitionId, HLCTimestamp readTimestamp, out long generation)
    {
        generation = 0;

        if (Obstacle(partitionId) is { } obstacle)
            return Decline(obstacle);

        (long closedMs, generation) = closed.Read(partitionId);

        if (closedMs == 0)
            return Decline(ReplicaReadDecline.Fenced);

        return readTimestamp.L <= closedMs || Decline(ReplicaReadDecline.NotClosed);
    }

    private bool TryAdmitPrefix(int partitionId, string prefix, HLCTimestamp readTimestamp, out long generation)
    {
        if (!IsKeyRangePrefix(prefix))
            return TryAdmit(partitionId, readTimestamp, out generation);

        generation = 0;
        return Decline(ReplicaReadDecline.KeyRange);
    }

    /// <summary>Whether what this node read of <paramref name="partitionId"/> since <paramref name="generation"/> was
    /// taken can be answered.</summary>
    private bool IsStillServed(int partitionId, long generation) =>
        closed.IsCurrent(partitionId, generation)
        && !runtime.DivergenceContainment.IsGated(partitionId)
        && !runtime.RangeSealGate.MayRefuse(partitionId);

    private bool IsPrefixAnswerValid(int partitionId, string prefix, long generation, bool answered)
    {
        if (!answered)
            return Decline(ReplicaReadDecline.Unanswered);

        return (IsStillServed(partitionId, generation) && !IsKeyRangePrefix(prefix)) || Decline(ReplicaReadDecline.Discarded);
    }

    private bool IsKeyRangeKey(string key) => RangeRouting.IsKeyRange(runtime.KeySpaceRegistry, key);

    private bool IsKeyRangePrefix(string prefix) =>
        runtime.KeySpaceRegistry.GetMode(KeyValueKeySpace.OfPrefix(prefix)) == RoutingMode.KeyRange;

    private bool Decline(ReplicaReadDecline reason)
    {
        Interlocked.Increment(ref declined[(int)reason]);
        ReplicaReadMetrics.Declined(reason);
        return false;
    }

    private void Count(ReplicaReadKind kind)
    {
        Interlocked.Increment(ref served[(int)kind]);
        ReplicaReadMetrics.Served(kind);
    }
}
