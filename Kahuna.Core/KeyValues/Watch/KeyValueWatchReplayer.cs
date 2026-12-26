using System.Diagnostics.Metrics;

using Kommander;
using Kommander.Data;
using Kommander.Time;
using Kommander.WAL;

using Kahuna.Server.KeyValues.Transactions;
using Kahuna.Server.KeyValues.Transactions.Data;
using Kahuna.Server.Persistence.Pitr;
using Kahuna.Server.Replication;
using Kahuna.Server.Replication.Protos;
using Kahuna.Shared.KeyValue;

namespace Kahuna.Server.KeyValues.Watch;

/// <summary>
/// Replays one partition's retained history into a watch that resumes from a cursor W, then hands the watch over to
/// the live stream with no gap.
///
/// <para><b>Where the replay starts.</b> With the commit admission window, every commit above W comes from an entry
/// whose time is above <c>W − MaxClockLeadMs</c>: a write outside a transaction is reported at the entry that admitted
/// it, and a durable transaction at its settle, which follows its prepare, whose time is above the commit timestamp
/// minus the bound. So the replay reads from the first committed entry at or after <c>W − MaxClockLeadMs</c>
/// (<see cref="FirstReplayIndex"/>), and every prepare a replayed event needs is inside the range. An entry admitted
/// with no bound breaks that proof; the partition's unbounded commit ceiling (<see cref="PartitionHistoryBounds"/>)
/// says how high such commits reach, and a cursor below it is refused.</para>
///
/// <para><b>Where it ends.</b> The watch registered before the replay started and holds back the partition's live
/// items with their log index. The replay reads through <c>L1</c>, the highest entry whose apply had started when the
/// replay began: every entry above it applies after the registration and reaches the watch live; every entry at or
/// below it is in the log. The held-back items at or below <c>L1</c> are dropped, and the rest follow the replay.</para>
///
/// <para><b>Same classification as live.</b> A write made outside a transaction is reported as the replicator reports
/// it (not a transaction's materialization, not a range-move copy, not refused by the window), and held behind a key
/// whose intent is pending. Intent commands go through <see cref="PreparedIntentStateMachine"/>, the function the live
/// store applies, with the store's own checks before it (a re-driven prepare of a settled identity, the admission
/// verdict); a durable transaction's write is reported where the live store reports it, at the commit resolve that
/// takes a pending intent to committed, followed by its transaction end when it was the transaction's last pending
/// intent on the partition. The replay can report a repeat the live path's ledger would have suppressed; delivery is
/// at-least-once and the consumer drops a mutation it already holds.</para>
///
/// <para><b>Refused prepares.</b> The live store refuses a prepare on grounds that the replayed entries do not tell. For
/// a staged prepare these are the committed-head ledger and the term. For any prepare it is a settlement of the same
/// transaction before the replayed range. So the replay cannot judge a staged prepare where it stands, nor which of two
/// transactions holds a key. At the first such case it reads ahead once and finds which prepares of the rest of the
/// range hold their key until a commit, or hold it now in the live store (<see cref="ReadPreparesAhead"/>). The
/// other ones produce no event and hold nothing back, whether they were refused or aborted. A range with no such case is
/// read once, and the live store then tells at the end which intents are still pending.</para>
///
/// <para><b>Never a silent gap.</b> The watch ends with <c>HistoryUnavailable</c> when the replay cannot prove it has
/// every entry it needs: the window is off, the cursor is below the unbounded commit ceiling, a snapshot install
/// covers the start, the entry before the start was compacted (entries the start needed may have gone with it), or an
/// index between the start and <c>L1</c> is missing.</para>
///
/// <para><b>Lifetime.</b> A replay stops as soon as its watch ends (it checks between entries), and the node runs at
/// most its limit of replays at once: the service reserves a slot per resumed partition before it registers.</para>
/// </summary>
internal sealed class KeyValueWatchReplayer
{
    private const int PageSize = 512;

    private static readonly Counter<long> Replays =
        KeyValueWatchMetrics.Meter.CreateCounter<long>(
            "kahuna.kv.watch.replays_total",
            description: "Watch resumes replayed per partition, by outcome (replayed, history_unavailable, cancelled).");

    private readonly IRaft raft;

    private readonly Func<int, long> liveIndex;

    private readonly PartitionHistoryBounds historyBounds;

    private readonly bool windowOn;

    private readonly ILogger<IKahuna> logger;

    private readonly int maxConcurrentReplays;

    // The node's live intents: they tell which prepares of the replayed range are still pending.
    private readonly PreparedIntentStore liveIntents;

    private int runningReplays;

    public KeyValueWatchReplayer(IRaft raft, Func<int, long> liveIndex, PartitionHistoryBounds historyBounds, bool windowOn, ILogger<IKahuna> logger, PreparedIntentStore liveIntents, int maxConcurrentReplays = 0)
    {
        this.raft = raft;
        this.liveIndex = liveIndex;
        this.historyBounds = historyBounds;
        this.windowOn = windowOn;
        this.logger = logger;
        this.maxConcurrentReplays = maxConcurrentReplays;
        this.liveIntents = liveIntents;
    }

    /// <summary>Replays running on the node now.</summary>
    internal int RunningReplays => Volatile.Read(ref runningReplays);

    /// <summary>Reserves <paramref name="count"/> replay slots, or none when the node's limit would be passed. Each
    /// reserved slot is consumed by one <see cref="Start"/>, which frees it when its replay ends; a slot reserved and
    /// never started is handed back with <see cref="ReleaseSlots"/>.</summary>
    internal bool TryReserveSlots(int count)
    {
        int now = Interlocked.Add(ref runningReplays, count);
        if (maxConcurrentReplays <= 0 || now <= maxConcurrentReplays)
            return true;

        Interlocked.Add(ref runningReplays, -count);
        return false;
    }

    /// <summary>Hands back reserved slots that were never started.</summary>
    internal void ReleaseSlots(int count) => Interlocked.Add(ref runningReplays, -count);

    /// <summary>Starts the replay of <paramref name="partitionId"/> from <paramref name="from"/> into
    /// <paramref name="watch"/>, off the caller's thread, in a slot reserved with <see cref="TryReserveSlots"/>. Call it
    /// after the watch is registered with the partition held back. The task ends when the replay hands over, fails, or
    /// the watch ends.</summary>
    public Task Start(KeyValueWatch watch, int partitionId, HLCTimestamp from) =>
        Task.Run(() => RunAsync(watch, partitionId, from));

    /// <summary>
    /// The first index a replay from <paramref name="from"/> reads on <paramref name="partitionId"/>: the first
    /// committed entry at or after <c>from − MaxClockLeadMs</c>, moved back over the applied rows just before it that
    /// still read Proposed. Zero or less when no committed entry is that recent. The replay also reads the entry before
    /// this one, as proof that the search did not start after missing history, so a history pin keeps that one too.
    /// </summary>
    internal static long FirstReplayIndex(IWAL wal, int partitionId, HLCTimestamp from)
    {
        HLCTimestamp start = new(from.N, from.L - CommitAdmission.MaxClockLeadMs, from.C);

        long first = LogTimeIndex.FirstIndexAtOrAfter(wal, partitionId, start);
        if (first <= 0)
            return first;

        // The search sees committed rows only, but an applied entry can still read Proposed (a new leader's
        // inherited entry before its re-commit is durable). Start before such rows: an entry older than the start
        // reports nothing above the cursor, so replaying it costs only the read.
        while (first > 1 && ReadOne(wal, partitionId, first - 1) is { Type: RaftLogType.Proposed } earlier && earlier.Time >= start)
            first--;

        return first;
    }

    private async Task RunAsync(KeyValueWatch watch, int partitionId, HLCTimestamp from)
    {
        CancellationToken lifetime = watch.Lifetime;

        try
        {
            if (!windowOn)
            {
                Unavailable(watch, partitionId, "the commit admission window is off");
                return;
            }

            HLCTimestamp ceiling = historyBounds.UnboundedCeiling(partitionId);
            if (ceiling > from)
            {
                Unavailable(watch, partitionId, $"an entry admitted with no commit bound carries a commit at {ceiling}, above the cursor");
                return;
            }

            // Read after the registration: see the type's remarks.
            long live = liveIndex(partitionId);

            IWAL wal = raft.WalAdapter;
            long boundary = historyBounds.InstallBoundary(partitionId);

            long first = live <= 0 ? -1 : FirstReplayIndex(wal, partitionId, from);

            if (first < 0 || first > live)
            {
                // No applied entry at or after the start: nothing above the cursor has committed here yet, provided the
                // log still reaches back past the start (the last applied entry is retained and older than it).
                if (live > 0 && (live <= boundary || ReadOne(wal, partitionId, live) is null))
                {
                    Unavailable(watch, partitionId, $"the entries before the start index were compacted (applied {live})");
                    return;
                }

                Replays.Add(1, new KeyValuePair<string, object?>("outcome", "replayed"));
                watch.CompleteReplay(partitionId, live);
                return;
            }

            if (first <= boundary)
            {
                Unavailable(watch, partitionId, $"a snapshot install covers the start index {first} (installed through {boundary})");
                return;
            }

            // The entry before the start must be retained: if it was compacted, entries the start needed may have
            // been compacted with it, and the binary search could only see what is left.
            if (first > 1 && ReadOne(wal, partitionId, first - 1) is null)
            {
                Unavailable(watch, partitionId, $"the entry before the start index {first} was compacted");
                return;
            }

            ReplayClassifier classifier = new(
                watch, partitionId, from,
                (start, pending) => ReadPreparesAhead(watch, wal, partitionId, start, live, pending, lifetime),
                lifetime);

            long next = first;
            while (next <= live)
            {
                lifetime.ThrowIfCancellationRequested();

                List<RaftLog> page = wal.ReadLogsRange(partitionId, next, PageSize);

                if (page.Count == 0)
                {
                    Unavailable(watch, partitionId, $"entry {next} is missing from the retained log");
                    return;
                }

                foreach (RaftLog log in page)
                {
                    if (log.Id > live)
                        break;

                    if (log.Id != next)
                    {
                        Unavailable(watch, partitionId, $"entry {next} is missing from the retained log (found {log.Id})");
                        return;
                    }

                    next++;

                    lifetime.ThrowIfCancellationRequested();

                    // An applied entry is committed. A row can still read Proposed when its re-commit is not durable yet
                    // (a new leader's inherited entry), so only a rolled-back row is skipped here.
                    if (log.Type is RaftLogType.RolledBack or RaftLogType.ProposedCheckpoint or RaftLogType.CommittedCheckpoint)
                        continue;

                    if (!await classifier.ReplayAsync(log).ConfigureAwait(false))
                        return;
                }
            }

            if (!await classifier.ReleaseSettledAsync(live).ConfigureAwait(false))
                return;

            Replays.Add(1, new KeyValuePair<string, object?>("outcome", "replayed"));
            watch.CompleteReplay(partitionId, live);
        }
        catch (OperationCanceledException) when (lifetime.IsCancellationRequested)
        {
            Replays.Add(1, new KeyValuePair<string, object?>("outcome", "cancelled"));
        }
        catch (Exception ex)
        {
            logger.LogWarning(ex, "Watch replay of partition {PartitionId} failed", partitionId);
            Unavailable(watch, partitionId, "the replay failed");
        }
        finally
        {
            Interlocked.Decrement(ref runningReplays);
        }
    }

    /// <summary>What a replay knows of the prepares of its range from the entries ahead of it.</summary>
    /// <param name="WithoutCommit">The prepares that no commit follows and that are not pending in the live store:
    /// refused ones and aborted ones. Each has the index of its first such entry. A copy of a committed prepare that
    /// arrived after its settlement is one of them, and the prepare before the settlement is not.</param>
    /// <param name="LastCopy">The index of the last copy of each prepare that arrived more than once before its
    /// settlement.</param>
    private sealed record PreparesAhead(Dictionary<PreparedIntentIdentity, long> WithoutCommit, Dictionary<PreparedIntentIdentity, long> LastCopy);

    /// <summary>Reads the entries from <paramref name="start"/> on for <see cref="PreparesAhead"/>. Null when the watch
    /// ended because an entry is missing.</summary>
    /// <param name="through">The last entry of the replay.</param>
    /// <param name="pending">The intents that the replay holds as pending at <paramref name="start"/>.</param>
    private PreparesAhead? ReadPreparesAhead(
        KeyValueWatch watch, IWAL wal, int partitionId, long start, long through, IEnumerable<PreparedIntent> pending, CancellationToken lifetime)
    {
        Dictionary<PreparedIntentIdentity, long> open = [], lastCopy = [];

        foreach (PreparedIntent intent in pending)
            open[new PreparedIntentIdentity(intent.TransactionId, intent.Epoch, intent.Key)] = 0;

        void Follow(RaftLog log, bool inRange)
        {
            if (log.Type is RaftLogType.RolledBack or RaftLogType.ProposedCheckpoint or RaftLogType.CommittedCheckpoint
                || !OnePhaseBundleEntry.TryGetIntentCommands(log.LogType, log.LogData, out PreparedIntentCommand[]? commands))
                return;

            foreach (PreparedIntentCommand command in commands)
            {
                if (command is ResolveIntentCommand { Commit: true } commit)
                {
                    open.Remove(new PreparedIntentIdentity(commit.TransactionId, commit.Epoch, commit.Key));
                    continue;
                }

                if (command is not PrepareIntentCommand { Intent: { IsPending: true } intent })
                    continue;

                PreparedIntentIdentity identity = new(intent.TransactionId, intent.Epoch, intent.Key);

                if (open.ContainsKey(identity))
                    lastCopy[identity] = log.Id;
                else if (inRange)
                    open[identity] = log.Id;
            }
        }

        if (!Read(watch, wal, partitionId, start, through, log => Follow(log, inRange: true), lifetime))
            return null;

        List<PreparedIntentIdentity> live = [];

        foreach (PreparedIntentIdentity identity in open.Keys)
        {
            if (liveIntents.GetByIdentity(identity.TransactionId, identity.Epoch, identity.Key) is { IsPending: true })
                live.Add(identity);
        }

        // An intent that settled after the last entry of the replay is not pending in the live store any more. Its
        // settlement reaches the watch live. The live store can also hold an intent whose accepted copy came after that
        // entry. The apply of each of these started before the store was read, so its entry is at or below the position
        // read now.
        long appliedThrough = open.Count == 0 ? through : liveIndex(partitionId);

        if (!Read(watch, wal, partitionId, through + 1, appliedThrough, log => Follow(log, inRange: false), lifetime))
            return null;

        foreach (PreparedIntentIdentity identity in live)
            open.Remove(identity);

        return new PreparesAhead(open, lastCopy);
    }

    /// <summary>Gives each entry from <paramref name="first"/> through <paramref name="last"/> to
    /// <paramref name="each"/>. Ends the watch and returns false when one is missing.</summary>
    private bool Read(KeyValueWatch watch, IWAL wal, int partitionId, long first, long last, Action<RaftLog> each, CancellationToken lifetime)
    {
        long next = first;

        while (next <= last)
        {
            lifetime.ThrowIfCancellationRequested();

            List<RaftLog> page = wal.ReadLogsRange(partitionId, next, PageSize);

            if (page.Count == 0)
            {
                Unavailable(watch, partitionId, $"entry {next} is missing from the retained log");
                return false;
            }

            foreach (RaftLog log in page)
            {
                if (log.Id > last)
                    return true;

                if (log.Id != next)
                {
                    Unavailable(watch, partitionId, $"entry {next} is missing from the retained log (found {log.Id})");
                    return false;
                }

                next++;
                each(log);
            }
        }

        return true;
    }

    private static RaftLog? ReadOne(IWAL wal, int partitionId, long index)
    {
        List<RaftLog> rows = wal.ReadLogsRange(partitionId, index, 1);
        return rows.Count > 0 && rows[0].Id == index ? rows[0] : null;
    }

    private void Unavailable(KeyValueWatch watch, int partitionId, string reason)
    {
        Replays.Add(1, new KeyValuePair<string, object?>("outcome", "history_unavailable"));

        if (logger.IsEnabled(LogLevel.Information))
            logger.LogInformation("Watch resume on partition {PartitionId} answered HistoryUnavailable: {Reason}", partitionId, reason);

        watch.End(KeyValueWatchFrame.ForHistoryUnavailable(partitionId));
    }

    /// <summary>
    /// Turns replayed entries into the frames the live sources would have produced, applying the intent commands of
    /// the replayed range to its own intent map with the live state machine. Every intent whose commit lies above the
    /// cursor was prepared inside the replayed range.
    /// </summary>
    private sealed class ReplayClassifier
    {
        private readonly KeyValueWatch watch;

        private readonly int partitionId;

        private readonly HLCTimestamp from;

        private readonly CancellationToken lifetime;

        private readonly Func<long, IEnumerable<PreparedIntent>, PreparesAhead?> readPreparesAhead;

        // What the entries ahead tell, once the replay met a prepare that it cannot judge. Null before that: until then
        // the state machine of the live store gives the verdict of each prepare.
        private PreparesAhead? ahead;

        // The intents of the replayed range, by key, as the live store would hold them.
        private readonly Dictionary<string, PreparedIntent> intents = new(StringComparer.Ordinal);

        // The identities whose resolved intent the replayed range removed: a later prepare of one is a re-driven
        // duplicate the live store rejects.
        private readonly HashSet<(HLCTimestamp TransactionId, long Epoch, string Key)> settled = [];

        // Pending intents per transaction attempt, kept as the live store's index keeps them.
        private readonly Dictionary<(HLCTimestamp TransactionId, long Epoch), int> pending = [];

        // The intents by key from the read ahead on. Each pending one here commits, in the replayed range or
        // live. It can be here before it held the key, because a refused copy of a prepare looks like an accepted one,
        // so two can be here at once and none refuses another. The commit of an intent proves that it held the key and
        // that the others at the key did not. A key moves here from the map above with its next command.
        private readonly Dictionary<string, List<PreparedIntent>> candidates = new(StringComparer.Ordinal);

        // The keys with a write that the watch holds for this replay.
        private readonly HashSet<string> holding = new(StringComparer.Ordinal);

        public ReplayClassifier(
            KeyValueWatch watch, int partitionId, HLCTimestamp from,
            Func<long, IEnumerable<PreparedIntent>, PreparesAhead?> readPreparesAhead,
            CancellationToken lifetime)
        {
            this.watch = watch;
            this.partitionId = partitionId;
            this.from = from;
            this.readPreparesAhead = readPreparesAhead;
            this.lifetime = lifetime;
        }

        /// <summary>Replays one applied entry. False once the watch ended.</summary>
        public async ValueTask<bool> ReplayAsync(RaftLog log)
        {
            if (log.LogData is null || log.LogData.Length == 0)
                return true;

            if (log.LogType == ReplicationTypes.KeyValues)
                return await ReplayRecordAsync(log).ConfigureAwait(false);

            // A prepared-intent delta, or the prepare part of a one-phase bundle entry, judged by the time of its entry.
            if (OnePhaseBundleEntry.TryGetIntentCommands(log.LogType, log.LogData, out PreparedIntentCommand[]? commands))
                return await ReplayDeltaAsync(log, commands).ConfigureAwait(false);

            return true;
        }

        private async ValueTask<bool> ReplayRecordAsync(RaftLog log)
        {
            KeyValueMessage message = ReplicationSerializer.UnserializeKeyValueMessage(log.LogData);
            KeyValueRequestType type = KeyValueMessageDecoder.RecordType(message);

            if (KeyValueMessageDecoder.Classify(type) != KeyValueRecordKind.ValueMutation)
                return true;

            // A transaction's materialization repeats a decision the intent's settle reports; a range move's copy
            // repeats a mutation the source reported.
            if (message.TransactionIdNode != 0 || message.TransactionIdPhysical != 0 || message.TransactionIdCounter != 0 || message.StateTransferCopy)
                return true;

            HLCTimestamp lastModified = new(message.LastModifiedNode, message.LastModifiedPhysical, message.LastModifiedCounter);

            if (CommitAdmission.Judge(log.Time, lastModified, message.AdmissionLagMs) != CommitAdmissionVerdict.Admitted)
                return true;

            if (lastModified <= from || !watch.Scope.Matches(message.Key))
                return true;

            KeyValueWatchEventKind kind = type switch
            {
                KeyValueRequestType.TryDelete => KeyValueWatchEventKind.Deleted,
                KeyValueRequestType.TryExtend => KeyValueWatchEventKind.Extended,
                _ => KeyValueWatchEventKind.Set
            };

            byte[]? value = null;
            if (kind == KeyValueWatchEventKind.Set && !watch.KeysOnly)
                (_, value) = KeyValueMessageDecoder.Decode(message);

            KeyValueWatchEvent @event = new(
                message.Key,
                kind,
                value,
                message.Revision,
                new HLCTimestamp(message.ExpireNode, message.ExpirePhysical, message.ExpireCounter),
                lastModified,
                HLCTimestamp.Zero,
                partitionId);

            // Held behind the key's pending intent, as the replicator holds it live.
            if (!holding.Contains(@event.Key) && !IsHeld(@event))
                return await watch.DeliverReplayedAsync(KeyValueWatchFrame.ForEvent(@event), lifetime).ConfigureAwait(false);

            holding.Add(@event.Key);
            return watch.HoldReplayed(KeyValueWatchFrame.ForEvent(@event), @event.Key);
        }

        /// <summary>Delivers what waits behind <paramref name="key"/>. False once the watch ended.</summary>
        private async ValueTask<bool> ReleaseAsync(string key) =>
            !holding.Remove(key) || await watch.ReleaseReplayedAsync(key, lifetime).ConfigureAwait(false);

        private async ValueTask<bool> ReplayDeltaAsync(RaftLog log, PreparedIntentCommand[] commands)
        {
            foreach (PreparedIntentCommand command in commands)
            {
                if (!await ApplyAsync(log, command).ConfigureAwait(false))
                    return false;
            }

            return true;
        }

        // The live store's apply, minus what only the live path needs (the ledger, the fence, persistence).
        private async ValueTask<bool> ApplyAsync(RaftLog log, PreparedIntentCommand command)
        {
            // The question about a staged prepare settles nothing, and the log does not tell its answer.
            if (command is ClosePrepareCommand)
                return true;

            string key = command switch
            {
                PrepareIntentCommand prepare => prepare.Intent.Key,
                ResolveIntentCommand resolve => resolve.Key,
                RemoveIntentCommand remove => remove.Key,
                _ => ""
            };

            intents.TryGetValue(key, out PreparedIntent? existing);

            if (command is PrepareIntentCommand candidate)
            {
                if (settled.Contains((candidate.Intent.TransactionId, candidate.Intent.Epoch, key)))
                    return true;

                bool sameIdentity = existing is not null
                    && existing.TransactionId == candidate.Intent.TransactionId
                    && existing.Epoch == candidate.Intent.Epoch;

                if (candidate.AdmissionLagMs > 0
                    && !sameIdentity
                    && CommitAdmission.Judge(log.Time, candidate.Intent.CommitTimestamp, candidate.AdmissionLagMs) != CommitAdmissionVerdict.Admitted)
                    return true;
            }

            if (ahead is null && command is PrepareIntentCommand arriving && (arriving.Staged is not null || IsOther(existing, arriving.Intent)))
            {
                if (!await ReadAheadAsync(log.Id).ConfigureAwait(false))
                    return false;

                intents.TryGetValue(key, out existing);
            }

            if (ahead is not null)
                return await ApplyKnownAsync(log.Id, key, existing, command).ConfigureAwait(false);

            PreparedIntentApplyResult result = PreparedIntentStateMachine.Apply(existing, command);
            if (result.Outcome != TransactionApplyOutcome.Applied)
                return true;

            if (result.Intent is null)
                intents.Remove(key);
            else
                intents[key] = result.Intent;

            // The pending count of each attempt, moved as the live index moves it.
            bool drained = existing is { IsPending: true } && LeavePending(existing);

            if (result.Intent is { IsPending: true } installed)
                EnterPending(installed);

            if (command is RemoveIntentCommand && existing is { IsResolved: true })
                settled.Add((existing.TransactionId, existing.Epoch, key));

            if (existing is not { IsPending: true })
                return true;

            if (command is ResolveIntentCommand { Commit: true } && !await DeliverCommitAsync(key, existing, drained).ConfigureAwait(false))
                return false;

            // The intent left pending: what the replay held behind its key follows.
            return await ReleaseAsync(key).ConfigureAwait(false);
        }

        private static bool IsOther(PreparedIntent? existing, PreparedIntent intent) =>
            existing is not null && (existing.TransactionId != intent.TransactionId || existing.Epoch != intent.Epoch);

        /// <summary>
        /// Whether a write outside a transaction was applied over the value of an intent whose event did not come yet.
        /// The live store admits such a write only when the transaction is decided, and the write then has a later
        /// revision than the intent.
        /// </summary>
        private bool IsHeld(KeyValueWatchEvent write)
        {
            if (intents.TryGetValue(write.Key, out PreparedIntent? intent))
                return intent.IsPending;

            if (!candidates.TryGetValue(write.Key, out List<PreparedIntent>? atKey))
                return false;

            foreach (PreparedIntent candidate in atKey)
            {
                // With an earlier revision the write came before the copy of the prepare that the store accepted. An
                // extend keeps the revision of the value that it extends.
                if (candidate.IsPending
                    && (write.Revision > candidate.Revision || (write.Revision == candidate.Revision && write.Kind == KeyValueWatchEventKind.Extended)))
                    return true;
            }

            return false;
        }

        private static bool AnyPending(List<PreparedIntent> atKey)
        {
            foreach (PreparedIntent candidate in atKey)
            {
                if (candidate.IsPending)
                    return true;
            }

            return false;
        }

        /// <summary>
        /// Releases, at the end of the replayed range, what waits behind an intent that the live store does not hold as
        /// pending. The settlement of such an intent does not come to the watch: a copy of its prepare arrived after it.
        /// After a read ahead there is none. False once the watch ended.
        /// </summary>
        public async ValueTask<bool> ReleaseSettledAsync(long through) =>
            holding.Count == 0 || ahead is not null || await ReadAheadAsync(through + 1).ConfigureAwait(false);

        /// <summary>Finds the prepares that no commit follows, and forgets the pending intents that are among them.
        /// False once the watch ended.</summary>
        private async ValueTask<bool> ReadAheadAsync(long index)
        {
            List<PreparedIntent> held = [];
            foreach (PreparedIntent intent in intents.Values)
            {
                if (intent.IsPending)
                    held.Add(intent);
            }

            ahead = readPreparesAhead(index, held);
            if (ahead is null)
                return false;

            foreach (PreparedIntent intent in held)
            {
                if (!NoCommitFollows(intent, 0))
                    continue;

                intents.Remove(intent.Key);
                LeavePending(intent);

                if (!await ReleaseAsync(intent.Key).ConfigureAwait(false))
                    return false;
            }

            return true;
        }

        private bool NoCommitFollows(PreparedIntent intent, long index) =>
            ahead!.WithoutCommit.TryGetValue(new PreparedIntentIdentity(intent.TransactionId, intent.Epoch, intent.Key), out long since) && index >= since;

        /// <summary>
        /// Whether another transaction than the one at <paramref name="own"/> holds the key at the entry
        /// <paramref name="index"/>. One that settles after the entry and has no copy of its prepare after it holds the
        /// key now. An intent with a commit at or below the cursor can have settled before the replayed range, so it
        /// proves nothing, and its event is not due.
        /// </summary>
        private bool IsHeldByAnother(List<PreparedIntent> atKey, int own, long index)
        {
            for (int i = 0; i < atKey.Count; i++)
            {
                PreparedIntent other = atKey[i];

                if (i != own && other.IsPending && other.CommitTimestamp > from
                    && (!ahead!.LastCopy.TryGetValue(new PreparedIntentIdentity(other.TransactionId, other.Epoch, other.Key), out long last) || last < index))
                    return true;
            }

            return false;
        }

        private void EnterPending(PreparedIntent intent)
        {
            (HLCTimestamp, long) attempt = (intent.TransactionId, intent.Epoch);
            pending[attempt] = pending.GetValueOrDefault(attempt) + 1;
        }

        /// <summary>Takes one intent off the pending count of its attempt. True when it was the last one.</summary>
        private bool LeavePending(PreparedIntent intent)
        {
            (HLCTimestamp, long) attempt = (intent.TransactionId, intent.Epoch);
            int left = pending.GetValueOrDefault(attempt) - 1;

            if (left <= 0)
            {
                pending.Remove(attempt);
                return true;
            }

            pending[attempt] = left;
            return false;
        }

        /// <summary>Applies one command after the read ahead (see <see cref="candidates"/>).</summary>
        private async ValueTask<bool> ApplyKnownAsync(long index, string key, PreparedIntent? existing, PreparedIntentCommand command)
        {
            if (!candidates.TryGetValue(key, out List<PreparedIntent>? atKey))
            {
                if (existing is null && command is not PrepareIntentCommand)
                    return true;

                atKey = [];

                if (existing is not null)
                {
                    atKey.Add(existing);
                    intents.Remove(key);
                }

                candidates[key] = atKey;
            }

            switch (command)
            {
                case PrepareIntentCommand prepare:
                    if (IndexOf(atKey, prepare.Intent.TransactionId, prepare.Intent.Epoch) < 0 && !NoCommitFollows(prepare.Intent, index))
                    {
                        atKey.Add(prepare.Intent);
                        if (prepare.Intent.IsPending)
                            EnterPending(prepare.Intent);
                    }

                    if (atKey.Count == 0)
                        candidates.Remove(key);

                    return true;

                case ResolveIntentCommand resolve:
                {
                    int own = IndexOf(atKey, resolve.TransactionId, resolve.Epoch);
                    if (own < 0 || !atKey[own].IsPending)
                        return true;

                    PreparedIntent settledIntent = atKey[own];

                    if (resolve.Commit && IsHeldByAnother(atKey, own, index))
                    {
                        // The live store has no intent of this transaction to settle.
                        LeavePending(settledIntent);
                        atKey.RemoveAt(own);
                        return true;
                    }

                    atKey[own] = settledIntent with { Resolution = resolve.Commit ? PreparedIntentResolution.Committed : PreparedIntentResolution.Aborted };
                    bool drained = LeavePending(settledIntent);

                    if (resolve.Commit)
                    {
                        // The committed intent held the key, so no other one here did. The accepted copy of each other
                        // one is still ahead.
                        for (int i = atKey.Count - 1; i >= 0; i--)
                        {
                            if (!atKey[i].IsPending)
                                continue;

                            LeavePending(atKey[i]);
                            atKey.RemoveAt(i);
                        }

                        if (!await DeliverCommitAsync(key, settledIntent, drained).ConfigureAwait(false))
                            return false;
                    }

                    return AnyPending(atKey) || await ReleaseAsync(key).ConfigureAwait(false);
                }

                case RemoveIntentCommand remove:
                {
                    int own = IndexOf(atKey, remove.TransactionId, remove.Epoch);
                    if (own < 0 || !atKey[own].IsResolved)
                        return true;

                    atKey.RemoveAt(own);
                    settled.Add((remove.TransactionId, remove.Epoch, key));

                    if (atKey.Count == 0)
                        candidates.Remove(key);

                    return true;
                }

                default:
                    return true;
            }
        }

        private static int IndexOf(List<PreparedIntent> atKey, HLCTimestamp transactionId, long epoch)
        {
            for (int i = 0; i < atKey.Count; i++)
            {
                if (atKey[i].TransactionId == transactionId && atKey[i].Epoch == epoch)
                    return i;
            }

            return -1;
        }

        /// <summary>Delivers the event of a pending intent that committed, what waited behind it, and the end of its
        /// transaction when it was the last one. A live watch gets them in this order too. False once the watch
        /// ended.</summary>
        private async ValueTask<bool> DeliverCommitAsync(string key, PreparedIntent existing, bool drained)
        {
            if (existing.CommitTimestamp > from && watch.Scope.Matches(key))
            {
                KeyValueWatchEventKind kind = PreparedIntentStore.WatchEventKindOf(existing);

                KeyValueWatchEvent @event = new(
                    key,
                    kind,
                    watch.KeysOnly || kind != KeyValueWatchEventKind.Set ? null : existing.Value,
                    existing.Revision,
                    existing.Expires,
                    existing.CommitTimestamp,
                    existing.TransactionId,
                    partitionId,
                    existing.Origin);

                if (!await watch.DeliverReplayedAsync(KeyValueWatchFrame.ForEvent(@event), lifetime).ConfigureAwait(false))
                    return false;
            }

            if (!await ReleaseAsync(key).ConfigureAwait(false))
                return false;

            // The watch delivers an end only for a transaction it delivered an event of.
            return !drained
                || await watch.DeliverReplayedAsync(KeyValueWatchFrame.ForTransactionEnd(partitionId, existing.TransactionId), lifetime).ConfigureAwait(false);
        }
    }
}
