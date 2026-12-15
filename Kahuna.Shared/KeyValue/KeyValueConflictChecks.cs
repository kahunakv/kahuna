
namespace Kahuna.Shared.KeyValue;

/// <summary>
/// Which classes of concurrent-transaction conflict the commit-time probe must answer for one key.
/// Combinable, and selected per key rather than per call: a transaction's read set and its write set need
/// different questions asked of the same batched probe.
/// </summary>
[Flags]
public enum KeyValueConflictChecks
{
    /// <summary>Ask nothing — the probe answers "no conflict" for the key.</summary>
    None = 0,

    /// <summary>
    /// A live write intent from another transaction: the in-memory intent placed while a peer stages its
    /// writes, or an undecided durable prepared intent (which survives leader change). This is the
    /// write-skew guard applied to a transaction's read set.
    /// </summary>
    WriteIntent = 1 << 0,

    /// <summary>
    /// A foreign range lock covering the key, exclusive or shared — a write needs exclusive on
    /// <c>[K,K]</c>, which is incompatible with both modes. This is the decide-time fence applied to a
    /// transaction's write set, catching a range lock acquired after the write was staged and therefore
    /// invisible to the write-time fence. A Shared or Exclusive acquire is refused over a key that carries a
    /// live foreign write intent, so this fence is reached by a write-fence lock (a split's quiesce), which
    /// steps around intents by design, and otherwise only as a backstop.
    /// </summary>
    ForeignRangeLock = 1 << 1,

    /// <summary>
    /// The key's committed head no longer matches the base the probe carries
    /// (<c>KeyValueConflictProbe.BaseRevision</c>). This is the post-prepare staged-base fence for a
    /// read-modify-write key: the pre-propose staged-base compare-and-set leaves a window between its
    /// probe and the prepare landing in which a competitor can commit the same base — under a paused
    /// coordinator whose in-memory write-intent lease lapsed, that admitted a silent lost update. Asked
    /// after the transaction's own durable prepared intents are live on every written key, the answer is
    /// stable: single-live-intent excludes any later competing commit until this transaction settles.
    /// Answered with <see cref="KeyValueResponseType.NotSet"/> (compare failed) rather than Aborted, so
    /// the caller can attribute the conflict precisely.
    /// </summary>
    StagedBase = 1 << 2,

    /// <summary>
    /// Pins the caller's own in-memory write intent on the key so no foreground writer can take it over
    /// before the caller's durable prepare lands. Asked by the finalize of a yielding transaction for every
    /// key it holds an intent on, before any other finalize step. Answers no conflict when the key's intent
    /// is owned by the caller and was not lost to a takeover, and <see cref="KeyValueResponseType.Aborted"/>
    /// when the intent is missing, foreign, or recorded as taken over — the loser must never commit a write
    /// to a key it lost. Has no effect on a key whose intent is already durably prepared.
    /// </summary>
    PinOwnIntent = 1 << 3,

    /// <summary>
    /// The partition that serves the key is no longer led under the Raft term the probe carries
    /// (<c>KeyValueConflictProbe.BaseRevision</c>). A lock — a point lock, a prefix lock, a range lock — lives
    /// only in the memory of the leader that granted it, and a leader change drops it without telling its
    /// holder. The grant reports the term it was issued under; this check, asked at commit of the confirmed
    /// current leader, proves that leadership has not changed since, and so that every lock the transaction
    /// was granted on the partition is still in force. Answers <see cref="KeyValueResponseType.Aborted"/>
    /// when the term differs. Under an unchanged term it answers <see cref="KeyValueResponseType.Unlocked"/>
    /// when the leader stopped honoring a range lock of the transaction because its lease ran out: the same
    /// leader, but no longer the same exclusion. Asked alone, never combined with another check: the key only
    /// routes the probe.
    /// </summary>
    LeaderTerm = 1 << 4,

    /// <summary>
    /// The caller's own staged write on the key is still covered by the write intent it was staged under. The
    /// commit timestamp is frozen before any prepare lands, and until the prepare does, that in-memory intent is
    /// the only thing a snapshot read that meets the staged write consults: it records the read's timestamp as
    /// the intent's commit floor (<see cref="CommitFloor"/>) while the commit can still be moved, and waits once
    /// the intent is claimed. If the intent lapsed, was replaced, or was dropped by a leader change, a read may
    /// already have answered the old value at a snapshot the commit would land inside, with no floor to show for
    /// it. Asked of the transaction's written keys at commit. Answers
    /// <see cref="KeyValueResponseType.Unlocked"/> when the intent was lost, and claims it for the commit
    /// otherwise, so it cannot lapse before the prepare or the one-phase bundle that follows this probe applies,
    /// and no later read pushes its floor. The node that answers "held" also reports the leadership term it
    /// confirmed the intent under, so the one-phase bundle can be fenced to that term.
    /// </summary>
    OwnStagedIntent = 1 << 5,

    /// <summary>
    /// Report the commit floor of the caller's own staged intent on the key: the highest snapshot timestamp a
    /// read was served the committed head at over that intent while the commit could still be moved. The caller
    /// must mint its commit timestamp strictly above the floor, or a snapshot already answered without the
    /// write would see it on its next ask. Asked together with <see cref="OwnStagedIntent"/>; the floor rides
    /// back beside the leadership terms. A participant that holds a floor on a persistent key and is asked
    /// <see cref="OwnStagedIntent"/> without this check answers <see cref="KeyValueResponseType.Unlocked"/>:
    /// the caller cannot honour a floor it does not ask for.
    /// </summary>
    CommitFloor = 1 << 6,

    /// <summary>
    /// Asked together with <see cref="LeaderTerm"/> by the commit of a transaction that holds a range lock. The
    /// leader records that the lock proof of the transaction reached it, with the record anchor that the probe
    /// carries (<c>KeyValueConflictProbe.RecordAnchorKey</c>), before it confirms its leadership. The check of a
    /// range lock whose session is lost reads that record: a lock that a commit proof passed is dropped only on
    /// the record at the anchor, because the commit can still be in flight. A leader that predates the check
    /// ignores it.
    /// </summary>
    RangeLockProof = 1 << 7
}
