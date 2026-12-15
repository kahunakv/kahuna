
using System.Collections.Concurrent;
using Kahuna.Server.Time;
using Kommander.Time;

namespace Kahuna.Server.KeyValues;

/// <summary>
/// The transactions that held a range lock on this node which the node stopped honoring before they released
/// it: the lease ran out with the lock still in the table, or a session-owned lock outlived its ceiling.
///
/// <para>A range lock is a lease in the memory of the partition leader. When the lease ends, the leader lets
/// other transactions into the range and nothing tells the holder, whose coordinator still lists the lock. An
/// unbroken leadership term says the lock was not dropped by a leader change; it says nothing about the lease.
/// So the leader remembers whom it stopped honoring, and the commit-time lock proof asks: a transaction found
/// here must not commit on what it read under the lock.</para>
///
/// <para>The entry is written in the same actor turn that first finds the lock dead, before that turn grants
/// or admits anything the lock would have refused. A proof that reads the registry after any such effect
/// therefore sees the entry. A proof that read it earlier is the lock's holder past its last operation, for
/// which the lapse is an early release.</para>
///
/// <para>The registry also records the lock proofs that reached this node for a transaction that holds a range
/// lock (<see cref="RecordCommitProof"/>), with the record anchor that the proof carried. The check of a range lock
/// whose session is lost (<see cref="KeyValueOrphanedRangeLock"/>) reads them: a commit whose proof passed can
/// still be in flight, so its locks are dropped only on the record at its anchor. A lock with no proof record is
/// dropped after its lapse is recorded (<see cref="TryRecordLapseWithoutCommitProof"/>), so a proof that comes
/// later refuses the commit.</para>
///
/// <para>Node-wide and shared by every key-value actor, because the proof is answered for a partition and not
/// by the actor that held the lock. It lives and dies with the node's in-memory lock state: a leader change is
/// caught by the term, and a restart drops both.</para>
/// </summary>
internal sealed class LapsedRangeLockRegistry
{
    internal const int SweepIntervalMs = 30_000;

    /// <summary>Retention used when the caller has no session bound to offer.</summary>
    private const int DefaultRetentionMs = 600_000;

    /// <summary>Holder transaction → the <see cref="NodeClock.TickCount64"/> past which the entry is forgotten.</summary>
    private readonly ConcurrentDictionary<HLCTimestamp, long> forgetAtTick = new();

    /// <summary>Transaction → the lock proof of its commit that reached this node.</summary>
    private readonly ConcurrentDictionary<HLCTimestamp, CommitProof> commitProofs = new();

    /// <summary>A lock proof that reached this node: the record anchor it carried, null for a transaction with no
    /// anchor, and the <see cref="NodeClock.TickCount64"/> past which the entry is forgotten.</summary>
    private sealed record CommitProof(string? AnchorKey, long ForgetAtTick);

    private readonly NodeClock clock;

    private long nextSweepTick;

    /// <param name="clock">The clock of the node, which measures the retention of an entry.</param>
    public LapsedRangeLockRegistry(NodeClock clock)
    {
        this.clock = clock;
        nextSweepTick = clock.TickCount64 + SweepIntervalMs;
    }

    /// <summary>Entries currently held, for tests and diagnostics.</summary>
    internal int Count => forgetAtTick.Count;

    /// <summary>Lock proof records currently held, for tests and diagnostics.</summary>
    internal int CommitProofCount => commitProofs.Count;

    /// <summary>
    /// Records that a range lock of <paramref name="transactionId"/> is no longer honored here. The entry is
    /// kept for <paramref name="retentionMs"/> of monotonic time, which the caller sets to the longest a
    /// session can live: past it no session of that transaction is left to ask.
    /// </summary>
    public void Record(HLCTimestamp transactionId, int retentionMs)
    {
        if (transactionId == HLCTimestamp.Zero)
            return;

        long now = clock.TickCount64;

        forgetAtTick[transactionId] = now + (retentionMs > 0 ? retentionMs : DefaultRetentionMs);

        SweepIfDue(now);
    }

    /// <summary>Whether a range lock of <paramref name="transactionId"/> stopped being honored on this node.</summary>
    public bool Contains(HLCTimestamp transactionId) => forgetAtTick.ContainsKey(transactionId);

    /// <summary>
    /// Records that the lock proof of the commit of <paramref name="transactionId"/>, a transaction that holds a
    /// range lock, reached this node with the record anchor <paramref name="anchorKey"/> (null when the transaction
    /// has none). The proof calls it before it confirms the leadership and reads <see cref="Contains"/>. A full
    /// fence follows the write, so that read cannot move before it (see <see cref="TryRecordLapseWithoutCommitProof"/>).
    /// The entry is kept for <paramref name="retentionMs"/> of monotonic time, or until a release of a range lock of
    /// the transaction on this node (<see cref="ForgetCommitProof"/>).
    /// </summary>
    public void RecordCommitProof(HLCTimestamp transactionId, string? anchorKey, int retentionMs)
    {
        if (transactionId == HLCTimestamp.Zero)
            return;

        long now = clock.TickCount64;

        commitProofs[transactionId] = new(anchorKey, now + (retentionMs > 0 ? retentionMs : DefaultRetentionMs));

        Interlocked.MemoryBarrier();

        SweepIfDue(now);
    }

    /// <summary>
    /// Whether the lock proof of a commit of <paramref name="transactionId"/> reached this node, and the record
    /// anchor it carried (null when the transaction has no anchor).
    /// </summary>
    public bool TryGetCommitProof(HLCTimestamp transactionId, out string? anchorKey)
    {
        if (commitProofs.TryGetValue(transactionId, out CommitProof? proof))
        {
            anchorKey = proof.AnchorKey;
            return true;
        }

        anchorKey = null;
        return false;
    }

    /// <summary>
    /// Forgets the lock proof of <paramref name="transactionId"/>, after this node released a range lock of the
    /// transaction. The coordinator releases a range lock only after the decision of its transaction is durable,
    /// or after it fenced a commit that was in flight, so a lock of the transaction that this node still holds
    /// cannot let a commit through any more.
    /// </summary>
    public void ForgetCommitProof(HLCTimestamp transactionId) => commitProofs.TryRemove(transactionId, out _);

    /// <summary>
    /// Records that this node stops honoring the range locks of <paramref name="transactionId"/>, unless the lock
    /// proof of its commit reached this node. Returns true when the lapse is recorded and no proof record exists
    /// after it: the caller may then drop the locks, and a proof that comes later finds the lapse and refuses the
    /// commit. Returns false when a proof record exists. A proof record that arrives between the first read and the
    /// lapse leaves the lapse recorded and returns false: the commit then fails its proof, or its proof passed and
    /// the caller keeps the locks.
    ///
    /// <para>The proof writes its record and then reads the lapses; this method writes the lapse and then reads the
    /// proof records. A full fence sits between the write and the read on each side, so at least one of them sees
    /// the write of the other.</para>
    /// </summary>
    public bool TryRecordLapseWithoutCommitProof(HLCTimestamp transactionId, int retentionMs)
    {
        if (commitProofs.ContainsKey(transactionId))
            return false;

        Record(transactionId, retentionMs);

        Interlocked.MemoryBarrier();

        return !commitProofs.ContainsKey(transactionId);
    }

    private void SweepIfDue(long now)
    {
        // One caller wins the sweep; the others only record.
        long due = Volatile.Read(ref nextSweepTick);
        if (now >= due && Interlocked.CompareExchange(ref nextSweepTick, now + SweepIntervalMs, due) == due)
            Sweep(now);
    }

    private void Sweep(long now)
    {
        foreach (KeyValuePair<HLCTimestamp, long> entry in forgetAtTick)
        {
            // Removes the pair as read, so an entry recorded again in the meantime keeps its new deadline.
            if (entry.Value <= now)
                forgetAtTick.TryRemove(entry);
        }

        foreach (KeyValuePair<HLCTimestamp, CommitProof> entry in commitProofs)
        {
            if (entry.Value.ForgetAtTick <= now)
                commitProofs.TryRemove(entry);
        }
    }
}
