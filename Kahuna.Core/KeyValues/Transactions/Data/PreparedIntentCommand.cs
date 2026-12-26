using System.Collections.Generic;
using Kahuna.Shared.KeyValue;
using Kommander.Time;

namespace Kahuna.Server.KeyValues.Transactions.Data;

/// <summary>
/// A transition submitted to the prepared-intent state machine. Applied deterministically on leader, follower,
/// WAL replay, and state-transfer replay against the current intent (if any) at the target key.
/// </summary>
internal abstract record PreparedIntentCommand;

/// <summary>Installs a prepared intent for its key. Idempotent for an exact-duplicate mutation; a different live
/// transaction on the same key conflicts and is never overwritten.</summary>
/// <param name="AdmissionLagMs">The lag bound of the commit admission window the prepare was proposed under; zero
/// when the window was off or when the prepare copies an existing intent (a range move's handoff). A positive bound
/// makes every replica admit the prepare only if the intent's commit timestamp falls inside the window around the
/// time of the log entry that carries it (see <see cref="CommitAdmission"/>); a refused prepare installs nothing.</param>
/// <param name="Staged">Set when the transaction commits with its staged record and its prepares, with no wait for
/// a decision. Every replica then judges the prepare at its log position (see <see cref="StagedPrepare"/>). Null for
/// the prepare of a two-phase or one-phase commit.</param>
internal sealed record PrepareIntentCommand(PreparedIntent Intent, long AdmissionLagMs = 0, StagedPrepare? Staged = null) : PreparedIntentCommand;

/// <summary>
/// What a staged prepare carries for the judgement at its apply. The transaction is committed when its staged
/// record and every staged prepare are durable and accepted, so no check can come after the prepare. Each replica
/// judges it from the log prefix of the partition alone, and a refused one installs nothing on any of them.
/// </summary>
/// <param name="ExclusionTerm">The Raft term in which the leader of the partition held the write intents and the
/// locks of the transaction. The prepare is refused when its log entry has another term: the exclusion under which
/// the transaction validated its reads ended with that leadership. Zero when no term is claimed.</param>
/// <param name="AcceptWindowMs">The prepare is refused when the time of its log entry is more than this many
/// milliseconds later than the commit timestamp. The memory of a refusal lives longer than the window, so a copy
/// that arrives late is never accepted after its refusal was forgotten. Zero for no bound.</param>
/// <param name="ReadDependencies">The read-only keys of the transaction on this partition. Carried by one prepare
/// of the partition; null on the others.</param>
internal sealed record StagedPrepare(
    long ExclusionTerm,
    long AcceptWindowMs,
    IReadOnlyList<BundledReadDependency>? ReadDependencies = null)
{
    /// <summary>The accept window of the staged records and prepares that this build writes. It must stay below the
    /// retention of a settled identity (60 s, the memory of a refused prepare) with a margin for the clock lead that
    /// the commit admission window permits.</summary>
    public const long DefaultAcceptWindowMs = 30_000;
}

/// <summary>
/// Asks in log order whether the prepare of one transaction attempt on one key was accepted, and refuses that
/// prepare from now on when it was not. The prepare is there: nothing changes, and the prepare is accepted for
/// good, because only a decision removes a pending intent. The prepare is not there: the identity is remembered as
/// a settled one, which refuses every copy of the prepare that arrives later.
/// </summary>
/// <param name="CommitTimestamp">The commit timestamp of the transaction. The refusal is remembered from the later
/// of this and the time of the log entry.</param>
internal sealed record ClosePrepareCommand(
    HLCTimestamp TransactionId,
    long Epoch,
    string Key,
    HLCTimestamp CommitTimestamp) : PreparedIntentCommand;

/// <summary>Records the transaction's terminal decision on its intent: commit (value will materialize) or abort
/// (value is discarded). Idempotent; never flips an already-resolved intent to the other outcome.</summary>
/// <param name="MaterializeOnResolve">On a commit, the apply of this resolve also installs the intent's committed
/// value as the key's visible revision, on every replica, from that replica's own copy of the intent — so no
/// separate materialization record is needed. Only written once every node applies it: an older node skips the
/// field and resolves without installing, which loses the value on that node.</param>
/// <param name="CommitTimestamp">The transaction's commit timestamp, carried only with
/// <paramref name="MaterializeOnResolve"/> so a reader of the log alone (the backup's applied barrier) can place
/// the rows this resolve installs without the intent. <see cref="HLCTimestamp.Zero"/> otherwise.</param>
internal sealed record ResolveIntentCommand(
    HLCTimestamp TransactionId,
    long Epoch,
    string Key,
    bool Commit,
    bool MaterializeOnResolve = false,
    HLCTimestamp CommitTimestamp = default) : PreparedIntentCommand;

/// <summary>Removes a resolved intent after its outcome has been materialized/discarded (garbage collection). A
/// pending intent may not be removed.</summary>
internal sealed record RemoveIntentCommand(
    HLCTimestamp TransactionId,
    long Epoch,
    string Key) : PreparedIntentCommand;

/// <summary>
/// Seeds one key's committed head into the ledger slice of the partition whose log carries the command: the
/// range-move hand-off of the committed-head memory. A split or merge moves a key's rows to another partition, but
/// the head its last transactional commit left behind lives in the SOURCE partition's slice, fed by the source
/// log. Without this seed the destination slice starts empty for the moved keys, and the staged-base fence on the
/// destination falls back to each node's copy of the source slice — a copy the destination's leader may hold
/// behind its replicas (apply lag), or not hold at all (it never hosted the source, or purged it after a
/// merge). A leader that admits a prepare its replicas refuse is exactly the shape that lets a stale-base commit
/// be acknowledged. Seeded through the destination's log, the head is replicated state ordered ahead of every
/// prepare the destination later judges, so leader and replicas reach the same verdict.
///
/// <para>Touches no intent: it applies as a monotonic head record (an older revision never overwrites a newer
/// one), so a re-driven hand-off and a restart replay fold idempotently. Carries no transaction identity.</para>
/// </summary>
internal sealed record SeedCommittedHeadCommand(
    string Key,
    long Revision,
    KeyValueState State,
    HLCTimestamp CommittedAt) : PreparedIntentCommand;
