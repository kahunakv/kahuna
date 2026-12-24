using System.Collections.Concurrent;
using Google.Protobuf;
using Kahuna.Server.KeyValues.Transactions.Data;
using Kahuna.Server.KeyValues.Writes;
using Kahuna.Server.Replication;
using Kahuna.Server.Replication.Protos;
using Kahuna.Shared.KeyValue;
using Kahuna.Utils;
using Kommander.Data;
using Kommander.Time;
using Microsoft.Extensions.Logging;

namespace Kahuna.Server.KeyValues.Transactions;

/// <summary>Stale-base fence judgement, wedge watchdog, and the one-phase bundled commit verdict of <see cref="PreparedIntentStore"/>.</summary>
internal sealed partial class PreparedIntentStore
{
    // ── Fence-wedge watchdog ─────────────────────────────────────────────────────
    //
    // A healthy fence refusal is transient: the client re-reads, validates the moved base, and the next
    // prepare passes. A key refusing over and over with the SAME frozen (validated base, committed head) pair
    // means this node's visible entry stopped converging with its committed head — the key is wedged and
    // effectively read-only, which previously ran for tens of minutes with nothing above Warning spam. The
    // streaks are advisory per-node observability, mutated under the apply gate, and pruned when the key's
    // fence passes or its head advances.

    private readonly record struct FenceRefusalStreak(long BaseRevision, long HeadRevision, long Count);

    private readonly ConcurrentDictionary<string, FenceRefusalStreak> fenceRefusalStreaks = new();

    // A storm reaches ~2,000-3,000 refusals/min on a wedged hot key; 50 consecutive identical refusals is far
    // beyond any healthy retry burst (the finalizer retries a prepare at most 8 times) while alarming within
    // seconds of wedge onset. Re-escalate periodically so a long-lived wedge stays visible in the log.
    private const int FenceWedgeAlarmThreshold = 50;

    private const int FenceWedgeReAlarmEvery = 10_000;

    // The self-healing trigger, deliberately far below the alarm: healthy contention never repeats the exact
    // same (validated base, committed head) pair this many times consecutively — a retrying client re-reads
    // the moved base, changing the pair and resetting the streak — while a wedged key repeats it forever. A
    // reconcile that heals re-arms nothing further; one that could not (or raced) fires again periodically.
    // The alarm at 50 therefore only ever fires when the repair itself is failing.
    private const int FenceWedgeRepairThreshold = 5;

    private const int FenceWedgeRepairRepeatEvery = 200;

    // Bounds the tracker: refusal streaks exist only for keys currently refusing, but a pathological workload
    // could touch many; past the cap new keys are simply not tracked (the metric still counts refusals).
    private const int FenceRefusalTrackerMaxKeys = 4_096;

    /// <summary>Records one fence refusal for the watchdog: escalates to the error log when the same key
    /// refuses repeatedly at an unchanged (base, committed head) pair, and returns whether the convergence
    /// repair hook is due for this refusal (rate-limited by the streak). <paramref name="baseRevision"/> is the
    /// revision the refused write was built on: its validated base, or the entry a colliding revision was
    /// staged over. <paramref name="headRevision"/> is the committed head the refusal was judged against, so
    /// the streak keys on the pair the fence saw and not on a head another slice happens to hold. Caller holds
    /// <see cref="applyGate"/>.</summary>
    private bool TrackFenceRefusal(string key, long baseRevision, long headRevision)
    {
        if (!fenceRefusalStreaks.TryGetValue(key, out FenceRefusalStreak streak)
            || streak.BaseRevision != baseRevision
            || streak.HeadRevision != headRevision)
        {
            if (fenceRefusalStreaks.Count >= FenceRefusalTrackerMaxKeys && !fenceRefusalStreaks.ContainsKey(key))
                return false;

            fenceRefusalStreaks[key] = new(baseRevision, headRevision, 1);
            return false;
        }

        long count = streak.Count + 1;
        fenceRefusalStreaks[key] = streak with { Count = count };

        if (count == FenceWedgeAlarmThreshold || (count > FenceWedgeAlarmThreshold && count % FenceWedgeReAlarmEvery == 0))
        {
            DurableTransactionMetrics.StagedBaseFenceWedgedKeys.Add(1);

            logger?.LogError(
                "Key {Key} refused {Count} consecutive prepares at a frozen pair (base revision {BaseRevision}, committed head {HeadRevision}): the node's visible entry has stopped converging with its committed head and the key is effectively read-only until it reconciles",
                key, count, baseRevision, headRevision);
        }

        return count == FenceWedgeRepairThreshold
            || (count > FenceWedgeRepairThreshold && count % FenceWedgeRepairRepeatEvery == 0);
    }

    /// <summary>Whether the staged-base fence judges a prepare at all: a write with a validated base, or any
    /// write that carries a revision. Only a validated-free revision-free write (<c>SET NOREV</c>, blind) has
    /// nothing the committed-head memory can check.</summary>
    private static bool IsFenceJudged(PreparedIntent intent) => intent.HasValidatedBase || !intent.NoRevision;

    /// <summary>
    /// Decides whether a freshly installed prepare deserves its acknowledgement, against the committed-head
    /// memory. Returns null to acknowledge, or the conflict reason; <paramref name="revisionCollision"/> tells
    /// the staged-revision rule refused it rather than the validated-base rule, and
    /// <paramref name="headRevision"/> is the head it was judged against (-1 when the memory held nothing).
    /// <para>
    /// The prepare is judged against the slice of <paramref name="partitionId"/>, the log that carries it, when
    /// that slice remembers the key, and against the widest memory only when it does not. A head another slice
    /// holds can be from a later point in time than this entry: a range move seeds the destination's slice with
    /// the moved keys' heads as of the cutover, and a node that applies the destination's log ahead of the
    /// source's — a restarted node catching up both — then judged the source's older prepares against those
    /// seeds, refused thousands of valid prepares and fired as many false vetoes (CamusDB bank-split,
    /// 2026-11-08: 11,401 refusals and 6,090 late vetoes on one node in 11 s). The carrying slice is ordered
    /// with the entry; the fallback keeps the protection for a key whose heads live in another slice only (a
    /// range moved on a build before the hand-off carried heads). Caller holds <see cref="applyGate"/>.
    /// </para>
    /// </summary>
    private string? EvaluateStagedBaseFence(PreparedIntent intent, int partitionId, out bool revisionCollision, out long headRevision) =>
        JudgeStagedBase(
            intent.Key, intent.TransactionId, intent.HasValidatedBase, intent.BaseRevision, intent.BaseState,
            intent.NoRevision, intent.KeepsRevision, intent.Revision, countAbsentHeadAdmission: true, out headRevision, out revisionCollision,
            sliceOf: partitionId, ownCommit: intent.CommitTimestamp);

    /// <summary>The ADVISORY fence decision of the replica verdict read (<see cref="EvaluateReplicaFenceVerdicts"/>)
    /// for an applied intent. Judges by key across every ledger slice this node holds — the two-phase
    /// acknowledgement is per-node advice, so the widest memory is the most useful — against the node-wide
    /// watermark. Returns null to admit, or the conflict reason. <paramref name="headRevision"/> reports the
    /// remembered head the verdict was judged against (-1 when the memory held nothing);
    /// <paramref name="revisionCollision"/> tells the staged-revision rule refused it. Only the apply path
    /// counts the absent-head admission; a verdict read must not inflate that counter. Caller holds
    /// <see cref="applyGate"/>.</summary>
    private string? JudgeStagedBase(PreparedIntent intent, bool countAbsentHeadAdmission, out long headRevision, out bool revisionCollision) =>
        JudgeStagedBase(
            intent.Key, intent.TransactionId, intent.HasValidatedBase, intent.BaseRevision, intent.BaseState,
            intent.NoRevision, intent.KeepsRevision, intent.Revision, countAbsentHeadAdmission, out headRevision, out revisionCollision);

    /// <summary>The field form of <see cref="JudgeStagedBase(PreparedIntent, bool, out long, out bool)"/>: the
    /// replica verdict read judges a prepare this node has not applied from the fields the ask carries, against
    /// the same memory and the same rules. With <paramref name="sliceOf"/> the head is read from that partition's
    /// slice when it remembers the key, and from every slice otherwise (see
    /// <see cref="EvaluateStagedBaseFence"/>). <paramref name="ownCommit"/> is the commit timestamp of the judged
    /// write when the caller judges a prepare at its apply, and <see cref="HLCTimestamp.Zero"/> otherwise.
    /// Caller holds <see cref="applyGate"/>.</summary>
    private string? JudgeStagedBase(
        string key, HLCTimestamp transactionId, bool hasValidatedBase, long baseRevision, KeyValueState baseState,
        bool noRevision, bool keepsRevision, long revision, bool countAbsentHeadAdmission, out long headRevision, out bool revisionCollision,
        int? sliceOf = null, HLCTimestamp ownCommit = default)
    {
        headRevision = -1;
        revisionCollision = false;

        // Staleness gate, the partner of retention pruning: a pruned head cannot be distinguished from "no
        // commit happened", so a prepare from a transaction that BEGAN before the retention horizon (its reads,
        // and therefore its base, may predate every retained head) must not be acknowledged on absence of
        // evidence. The transaction id is the begin HLC, so it lower-bounds every read the base came from.
        // Measured against the head watermark — an HLC from replicated commits — never a local clock. A blind
        // write has no base to verify, so the gate does not apply to it.
        // The size bound moves the horizon nearer on a slice over its head budget; the highest such floor on the
        // node applies, as the node-wide watermark does, because the head may come from any slice.
        if (hasValidatedBase && (IsOlderThanRetention(transactionId, ledgerWatermark) || transactionId.L < ledgerSizeFloor))
            return $"transaction began before the staged-base fence retention horizon; its validated base for key {key} cannot be verified";

        if (!TryFindHeadFor(sliceOf, key, out CommittedHead head, out bool fromAnotherSlice))
        {
            // The only silent path around the fence: nothing to check is indistinguishable from "no commit
            // ever happened" — count it so a loss investigation can tell proof-of-currency from absence.
            if (countAbsentHeadAdmission && hasValidatedBase)
                DurableTransactionMetrics.FenceAdmissionsAbsentHead.Add(1);
            return null;
        }

        headRevision = head.Revision;

        // A head that only another slice remembers, with the revision and the commit timestamp of the judged
        // write: it is that write. A commit timestamp is one mint of a coordinator's clock, so one transaction
        // attempt alone has it. The slice of the prepare's own log never held the key, and the other slice holds
        // the commit of this prepare: the source's prepare of a moved key on a node that already applied the
        // destination's seed of that commit. A competitor did not make this head, so there is nothing to
        // refuse, and a veto here would find the commit and count an acknowledged write as lost (CamusDB
        // append-split, 2026-11-23: 115 such vetoes on one restarted node, each for an insert that validated an
        // absent key against the head its own commit had made). A head of the prepare's own slice is always
        // judged: there the log orders every commit of the key before the prepare that follows it.
        if (fromAnotherSlice && ownCommit != HLCTimestamp.Zero && !noRevision && head.Revision == revision && head.CommittedAt == ownCommit)
        {
            DurableTransactionMetrics.StagedBaseFenceReplayedPrepares.Add(1, new KeyValuePair<string, object?>("reason", "own_commit"));
            return null;
        }

        if (hasValidatedBase)
        {
            string? baseConflict = JudgeBaseAgainstHead(key, baseRevision, baseState, head);
            if (baseConflict is not null)
                return baseConflict;
        }

        string? revisionConflict = JudgeRevisionAgainstHead(key, noRevision, keepsRevision, revision, head);
        revisionCollision = revisionConflict is not null;
        return revisionConflict;
    }

    /// <summary>
    /// The staged-revision rule shared by the coordinator's check before the proposal, the advisory fence and the
    /// deterministic bundled commit gate: a write that takes a new revision must stage it strictly above the key's
    /// committed head. Returns null to admit, or the conflict reason.
    ///
    /// <para>A revision identifies one committed mutation of a key, and every staging site allocates the next
    /// one from the entry it holds exclusively (a set and a delete both stage base+1), so a key's revisions
    /// only move forward and a head at or above the staged revision means another transaction already
    /// committed it. That is only reachable when the writer's exclusion was lost between staging and commit —
    /// its point lock and write intent lived in a deposed leader's memory — and committing it would put two
    /// records at one revision, the later silently replacing the earlier. A head below the staged revision is
    /// the ordinary case (non-transactional writes never feed the memory, so the head may lag the key).
    /// Revision-free writes allocate nothing and are not judged.</para>
    ///
    /// <para>An extend allocates nothing either: it stages the value and the revision of the entry it extends, under
    /// a new expiry (<paramref name="keepsRevision"/>). A value head at that revision is the write it extends, or
    /// another extend of it, so committing it cannot replace a value. Two extends of one revision are two writes of
    /// the expiry, and the one with the later commit timestamp stays. A head above the revision is a set or a delete
    /// that the extend did not see, and a delete at the revision ended the value: over either one the extend would
    /// bring back an old value, so it is refused.</para>
    /// </summary>
    private static string? JudgeRevisionAgainstHead(PreparedIntent intent, CommittedHead head) =>
        JudgeRevisionAgainstHead(intent.Key, intent.NoRevision, intent.KeepsRevision, intent.Revision, head);

    private static string? JudgeRevisionAgainstHead(string key, bool noRevision, bool keepsRevision, long revision, CommittedHead head)
    {
        if (noRevision || head.Revision < revision)
            return null;

        if (keepsRevision)
        {
            if (head.Revision == revision && head.State == KeyValueState.Set)
                return null;

            return $"committed head for key {key} is now revision {head.Revision}, {(head.State == KeyValueState.Set ? "a value" : "a delete")}: it replaced revision {revision}, which the staged extend keeps";
        }

        return $"staged revision {revision} for key {key} is already committed: committed head is revision {head.Revision}";
    }

    /// <summary>Whether this node's committed-head memory shows that <paramref name="staged"/> cannot commit under
    /// the staged-revision rule (<see cref="JudgeRevisionAgainstHead(PreparedIntent, CommittedHead)"/>), and why. The
    /// coordinator asks it before it proposes anything. Lock-free, and a replica's view: false proves nothing.</summary>
    internal bool CollidesWithCommittedHead(PreparedIntent staged, out string? reason)
    {
        reason = !staged.NoRevision && TryFindHead(staged.Key, out CommittedHead head) ? JudgeRevisionAgainstHead(staged, head) : null;
        return reason is not null;
    }

    /// <summary>The base-versus-head rule shared by the advisory fence and the deterministic bundled commit
    /// gate. Returns null to admit, or the conflict reason.</summary>
    private static string? JudgeBaseAgainstHead(string key, long baseRevision, KeyValueState baseState, CommittedHead head)
    {
        // BaseState says whether the validated base was an existing value (the finalize-input builder maps an
        // observed non-existent base to Undefined). PreparedIntent.UnknownBaseRevision (no base at all) never
        // reaches this method. A transactional delete recorded as the head keeps the key absent, so it is a
        // valid base for a validated-absent insert.
        //
        // An absent base carries the revision of the entry the read found absent: a tombstone, or a value whose
        // time to live had elapsed (see ReadObservationRevision). It is -1 when the key had no entry, or when
        // the read came through a path or a peer that does not record it. The head is the last transactional
        // commit of the key. It keeps no expiry, and a non-transactional write does not move it, so a value head
        // can stay on a key that is absent. A key's revisions only move forward, so a value head at or below the
        // absent revision is a write the absence came after: the expired value itself, or a value that a later
        // delete removed. Only a value head above it was committed after the read.
        if (baseState != KeyValueState.Set)
        {
            if (head.State != KeyValueState.Set || head.Revision <= baseRevision)
                return null;

            return baseRevision >= 0
                ? $"committed base for key {key} changed after validation: validated absent at revision {baseRevision}, committed head is now revision {head.Revision}"
                : $"committed base for key {key} changed after validation: validated absent, committed head is now revision {head.Revision}";
        }

        // Only a head that moved PAST the validated base is a conflict. A head at the base is exactly the
        // commit the read observed; a head behind the base means non-transactional writes advanced the key
        // after that commit — this memory can attest nothing newer there, and refusing would wedge every later
        // read-modify-write of the key until the entry ages out.
        return head.Revision > baseRevision
            ? $"committed base for key {key} changed after validation: validated revision {baseRevision}, committed head is now revision {head.Revision}"
            : null;
    }

    /// <summary>Whether a transaction that began at <paramref name="transactionId"/> predates the retention
    /// horizon measured from <paramref name="watermark"/>: its base or read may depend on a head the window no
    /// longer retains, so nothing about it can be verified. Never true while the watermark is unset.</summary>
    private bool IsOlderThanRetention(HLCTimestamp transactionId, HLCTimestamp watermark) =>
        watermark != HLCTimestamp.Zero && transactionId.L + stagedBaseFenceRetentionMs < watermark.L;

    /// <summary>Whether a head is inside the retention window measured from its slice's watermark — the
    /// logical presence the bundled commit gate judges by, independent of physical pruning.</summary>
    private bool IsWithinRetention(CommittedHead head, HLCTimestamp watermark) =>
        head.CommittedAt.L >= watermark.L - stagedBaseFenceRetentionMs;

    /// <summary>Whether a transaction that began at <paramref name="transactionId"/> predates a slice's horizon:
    /// the retention horizon measured from the slice's watermark, or the size floor when the size bound raised
    /// it above that. Never true without a slice.</summary>
    private bool IsOlderThanSliceHorizon(HLCTimestamp transactionId, PartitionLedger? ledger) =>
        ledger is not null && (IsOlderThanRetention(transactionId, ledger.Watermark) || transactionId.L < ledger.SizeFloor);

    /// <summary>Whether a head is logically present in its slice: inside the retention window and at or above
    /// the size floor, whether or not the physical prune ran.</summary>
    private bool IsWithinSliceHorizon(CommittedHead head, PartitionLedger ledger) =>
        IsWithinRetention(head, ledger.Watermark) && head.CommittedAt.L >= ledger.SizeFloor;

    /// <summary>The head the apply-time fence judges a prepare of <paramref name="sliceOf"/>'s log against: the
    /// head that slice remembers for the key, or, when it remembers none (or no slice is named), the highest
    /// head across every slice (<see cref="TryFindHead"/>). Lock-free, like the probes it serves.
    ///
    /// <para>A head that only another slice remembers is not used when this node routes the key to a partition
    /// other than the one whose log carries the prepare. The prepare is then history of a key that left the
    /// partition, the other slice is the key's present partition, and its head is from a later time than the
    /// entry. The routing is read only after another slice answered, which a key that never moved does not
    /// reach. A node that cannot route the key keeps the head: the verdict is advice, and the protection of a
    /// range moved before the hand-off carried heads depends on it.</para></summary>
    private bool TryFindHeadFor(int? sliceOf, string key, out CommittedHead head, out bool fromAnotherSlice)
    {
        int shardHash = OrdinalShardHasher.ShardHash(key);
        fromAnotherSlice = false;

        if (sliceOf is not int partitionId)
            return TryFindHead(key, shardHash, out head);

        if (ledgers.TryGetValue(partitionId, out PartitionLedger? slice) && slice.Heads.TryGetValue(key, shardHash, out head))
            return true;

        if (!TryFindHead(key, shardHash, out head))
            return false;

        fromAnotherSlice = true;

        if (partitionId != UnattributedPartition
            && resolvePartition is { } resolver
            && TryResolvePartition(resolver, key, out int owner)
            && owner != partitionId)
        {
            DurableTransactionMetrics.StagedBaseFenceReplayedPrepares.Add(1, new KeyValuePair<string, object?>("reason", "foreign_slice"));
            head = default;
            fromAnotherSlice = false;
            return false;
        }

        return true;
    }

    /// <summary>Finds a key's committed head across every ledger slice (the highest revision when several
    /// slices remember the key — a range that moved between partitions leaves its history behind). Lock-free;
    /// the advisory reads probe it per operation.</summary>
    private bool TryFindHead(string key, out CommittedHead head) => TryFindHead(key, OrdinalShardHasher.ShardHash(key), out head);

    /// <summary>The form of <see cref="TryFindHead(string, out CommittedHead)"/> for a caller that already has
    /// the shard hash of the key: every slice selects its shard from the same hash.</summary>
    private bool TryFindHead(string key, int shardHash, out CommittedHead head)
    {
        head = default;
        bool found = false;

        // Enumerated directly: ConcurrentDictionary.Values takes every bucket lock and copies a
        // snapshot list per call, while the enumerator is lock-free — this probe runs per prepare
        // apply under the apply gate.
        foreach (KeyValuePair<int, PartitionLedger> slice in ledgers)
        {
            if (slice.Value.Heads.TryGetValue(key, shardHash, out CommittedHead candidate) && (!found || candidate.Revision > head.Revision))
            {
                head = candidate;
                found = true;
            }
        }

        return found;
    }

    /// <summary>
    /// The deterministic verdict on a one-phase bundled commit at its apply position on
    /// <paramref name="partitionId"/>'s log, consumed by the transaction-record store's bundled commit gate.
    /// Every bundled key must be held by this transaction's live intent (the prepare applied earlier in the
    /// same atomic batch). When the command asks for apply-time validation, each co-bundled intent's validated
    /// base and staged revision and each carried read-only dependency are additionally judged against the
    /// partition's ledger slice: a foreign undecided or committed intent on a read key, a head above the
    /// validated base or the observed revision, a head at or above the staged revision (for an extend, a head that
    /// replaced the revision it keeps), a value above the revision
    /// where absence was validated, or a transaction older than the slice's retention horizon or size floor rejects. Only replicated state is consulted — the intent map, the slice's heads and its
    /// watermark — so every replica of the partition reaches the same verdict for the same log entry.
    /// Evaluated under the apply gate so the (intents, heads, watermark) read is one consistent state.
    /// </summary>
    internal BundledCommitJudgement JudgeBundledCommit(int partitionId, CommitTransactionCommand commit)
    {
        lock (applyGate)
        {
            ledgers.TryGetValue(partitionId, out PartitionLedger? ledger);
            if (commit.BundledPrepareKeys is not null)
            {
                foreach (string bundledKey in commit.BundledPrepareKeys)
                {
                    // By the identity of the transaction, in the map or covered: an intent of another log at
                    // the key did not refuse the bundle's prepare and does not hide its intent from the gate.
                    PreparedIntent? intent = GetByIdentity(commit.TransactionId, commit.Epoch, bundledKey);

                    if (intent is null)
                        return new(BundledCommitVerdict.PrepareMissing, $"bundled prepare for key {bundledKey} is not held by transaction {commit.TransactionId}");

                    if (!commit.ApplyTimeValidation || !IsFenceJudged(intent))
                        continue;

                    if (intent.HasValidatedBase && IsOlderThanSliceHorizon(commit.TransactionId, ledger))
                        return new(BundledCommitVerdict.StaleBase, $"transaction began before the ledger retention horizon; its validated base for key {bundledKey} cannot be verified");

                    if (ledger is null
                        || !ledger.Heads.TryGetValue(bundledKey, out CommittedHead head)
                        || !IsWithinSliceHorizon(head, ledger))
                        continue;

                    if (intent.HasValidatedBase)
                    {
                        string? conflict = JudgeBaseAgainstHead(bundledKey, intent.BaseRevision, intent.BaseState, head);
                        if (conflict is not null)
                            return new(BundledCommitVerdict.StaleBase, conflict);
                    }

                    // A blind write has no base, but its staged revision must still be new: a head already at it
                    // is another transaction's commit of that revision, and committing this bundle would put a
                    // second record at it that silently replaces the first. Final like a moved base — heads only
                    // advance — so it is reported as one and drives the same truthful conflict abort.
                    string? revisionConflict = JudgeRevisionAgainstHead(intent, head);
                    if (revisionConflict is not null)
                    {
                        DurableTransactionMetrics.StagedRevisionCollisions.Add(1);
                        return new(BundledCommitVerdict.StaleBase, revisionConflict);
                    }
                }
            }

            if (!commit.ApplyTimeValidation || commit.BundledReadDependencies is not { Count: > 0 } reads)
                return BundledCommitJudgement.Admitted;

            if (IsOlderThanSliceHorizon(commit.TransactionId, ledger))
                return new(BundledCommitVerdict.StaleRead, "transaction began before the ledger retention horizon; its read-set cannot be verified");

            foreach (BundledReadDependency read in reads)
            {
                // A foreign intent on a read key is a competitor's write that this transaction's validation
                // never saw: undecided, it may still commit over the read; committed, it already did. An
                // aborted holder never materializes and is no objection. Only an intent that holds the key
                // against this partition's log counts, as for a prepare: an intent that another log carried
                // is history of a key that moved, and no replica that applies the logs in step holds it here.
                PreparedIntent? holder = FindCompetitorAgainst(read.Key, partitionId, commit.TransactionId, commit.Epoch);
                if (holder is not null)
                    return new(BundledCommitVerdict.StaleRead, $"read key {read.Key} is held by a live prepared intent of transaction {holder.TransactionId}");

                if (ledger is null
                    || !ledger.Heads.TryGetValue(read.Key, out CommittedHead head)
                    || !IsWithinSliceHorizon(head, ledger))
                    continue;

                // The same rule as a validated base: an observed value is stale once a head moved past its
                // revision; an observed absence is stale once a head above the revision of the absence made the
                // key a value.
                string? conflict = JudgeBaseAgainstHead(
                    read.Key, read.ObservedRevision, read.ObservedExists ? KeyValueState.Set : KeyValueState.Undefined, head);
                if (conflict is not null)
                    return new(BundledCommitVerdict.StaleRead, conflict.Replace("committed base", "read dependency"));
            }

            return BundledCommitJudgement.Admitted;
        }
    }

}
