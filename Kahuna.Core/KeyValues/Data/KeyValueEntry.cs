
using System.Diagnostics.CodeAnalysis;
using Kahuna.Server.Time;
using Kommander.Time;

namespace Kahuna.Server.KeyValues;

/// <summary>
/// Represents a key/value entry that holds metadata, historical versions and state.
/// Used to manage the lifecycle and multi-version concurrency control (MVCC)
/// of key-value pairs, providing support for persistence, revisions, expiration and lock management.
/// </summary>
internal sealed class KeyValueEntry
{
    // Backing fields of the head and intent properties. Every setter below retracts the published head record
    // and queues a republish, so a reader on another thread can never observe a torn or superseded head: the
    // record is retracted before the first field of a multi-field install changes, and republished only at the
    // end of the actor turn, when the install is complete.
    private byte[]? headValue;
    private HLCTimestamp expires;
    private long revision;
    private HLCTimestamp lastModified;
    private KeyValueWriteIntent? writeIntent;
    private KeyValueReplicationIntent? replicationIntent;
    private InvalidateOrApplyData? pendingCommittedHead;
    private KeyValueMvccTable? mvccEntries;
    private KeyValueState state = KeyValueState.Set;

    /// <summary>
    /// The head record published for off-actor latest reads, or null when none is live. Set and cleared on the
    /// actor thread only (see <see cref="KeyValueContext.FlushHeadPublications"/>).
    /// </summary>
    internal PublishedHead? Published;

    /// <summary>
    /// The retracted record this entry left in its actor's table, until a new record replaces it or the entry
    /// leaves the store. The actor records on it why no new record was published. Actor thread only.
    /// </summary>
    internal PublishedHead? Retired;

    private KeyValueContext? owner;

    /// <summary>
    /// The context whose store this entry is resident in, or null when it is not resident. Set by
    /// <see cref="KeyValueContext.InsertStoreEntry"/>, cleared by <see cref="KeyValueContext.RemoveStoreEntry"/>.
    /// Lets a head change queue the entry for republication without the handler naming the context, and gives
    /// the <see cref="Revision"/> setter the node clock. An entry whose revision was set before it joined a store
    /// is stamped (<see cref="HeadSeenTicks"/>) when it joins.
    /// </summary>
    internal KeyValueContext? Owner
    {
        get => owner;
        set
        {
            owner = value;

            if (value is not null && HeadSeenRevision == revision && HeadSeenTicks == 0)
                HeadSeenTicks = value.Configuration.Clock.GetTimestamp();
        }
    }

    /// <summary>True while the entry waits in its owner's republish queue for the end of the current turn.</summary>
    internal bool PublishQueued;

    /// <summary>
    /// Transactional reads parked on this entry behind its live write intent (see
    /// <see cref="Handlers.IntentWaitRegistry"/>), or null when none is. Actor thread only.
    /// </summary>
    internal List<Handlers.ParkedIntentRead>? ParkedReads;

    /// <summary>
    /// Retracts the live published record, if any, and queues the entry for republication at the end of the
    /// actor turn. Called by every setter whose value an off-actor reader would serve or must defer to.
    /// </summary>
    private void HeadChanged()
    {
        if (Published is { } published)
        {
            published.Retract();
            Retired = published;
            Published = null;
        }

        Owner?.QueueHeadPublication(this);
    }

    /// <summary>
    /// Queues a new record of an unchanged head for the end of the actor turn. For an entry whose record was
    /// retracted ahead of an eviction that did not happen. Actor thread only.
    /// </summary>
    internal void RepublishHead() => HeadChanged();

    /// <summary>
    /// The current bucket of the key if any
    /// </summary>
    public string? Bucket { get; set; }
    
    /// <summary>
    /// The current value of the key.
    /// </summary>
    public byte[]? Value
    {
        get => headValue;
        set
        {
            headValue = value;
            HeadChanged();
        }
    }
    
    /// <summary>
    /// HLC timestamp when the key/value will expire
    /// </summary>
    public HLCTimestamp Expires
    {
        get => expires;
        set
        {
            expires = value;
            HeadChanged();
        }
    }
    
    /// <summary>
    /// Current modification revision
    /// </summary>
    /// <summary>
    /// The head revision that <see cref="HeadSeenTicks"/> belongs to. In memory only, written by the key's actor.
    /// </summary>
    internal long HeadSeenRevision = long.MinValue;

    /// <summary>
    /// The node clock (<see cref="NodeClock.GetTimestamp"/>) when <see cref="HeadSeenRevision"/> became the committed
    /// head in this process: stamped by the <see cref="Revision"/> setter, so at the install of a committed write,
    /// and also when the entry is loaded or created. A revision set while the entry is in no store is stamped when
    /// the entry joins a store (see <see cref="Owner"/>); until then the value is zero, which states nothing. A load
    /// stamps a time later than the true one. It never states an earlier time than the true one, which is what the
    /// read floor of a transaction relies on (see <c>TransactionReadFloors</c>).
    /// </summary>
    internal long HeadSeenTicks;

    public long Revision
    {
        get => revision;
        set
        {
            // The same revision set again is the same head: its stamp stands.
            if (value != revision)
            {
                HeadSeenRevision = value;
                HeadSeenTicks = owner?.Configuration.Clock.GetTimestamp() ?? 0;
            }

            revision = value;
            HeadChanged();
        }
    }

    /// <summary>
    /// The highest revision confirmed written to disk. Entry is dirty (ineligible for eviction)
    /// while <see cref="Revision"/> &gt; FlushedRevision — advanced only by a flush acknowledgement
    /// from the background writer after a confirmed store, never by elapsed time.
    /// Ephemeral entries set this equal to <see cref="Revision"/> at commit time — they have no
    /// disk copy, so the guard never applies. Entries loaded from disk are initialized to
    /// <see cref="Revision"/> as well. Default -1 ensures a newly-committed persistent entry is
    /// immediately marked dirty before any flush can occur.
    /// </summary>
    public long FlushedRevision { get; set; } = -1;
    
    /// <summary>
    /// HLC timestamp of the last time the key/value was used
    /// </summary>
    public HLCTimestamp LastUsed { get; set; }
    
    /// <summary>
    /// HLC timestamp of the last time the key was modified
    /// </summary>
    public HLCTimestamp LastModified
    {
        get => lastModified;
        set
        {
            lastModified = value;
            HeadChanged();
        }
    }

    /// <summary>
    /// Represents a potential write intent to modify the key
    /// </summary>
    public KeyValueWriteIntent? WriteIntent
    {
        get => writeIntent;
        set
        {
            writeIntent = value;
            HeadChanged();
        }
    }
    
    /// <summary>
    /// Represents an active replication intent for the key
    /// </summary>
    public KeyValueReplicationIntent? ReplicationIntent
    {
        get => replicationIntent;
        set
        {
            replicationIntent = value;
            HeadChanged();
        }
    }
    
    /// <summary>
    /// Recently archived revisions, keyed by revision number. Each entry carries the value plus
    /// the HLC timestamp at which it was committed, enabling snapshot-isolated reads via
    /// <see cref="TryGetRevisionAtOrBefore"/>. Bounded by RevisionsToKeepCached / RevisionRetention.
    /// Stored as a compact sorted array (<see cref="KeyValueRevisionHistory"/>) rather than a
    /// dictionary, eliminating per-bucket and per-entry hash-table overhead for the small n ≤ 17 bound.
    /// </summary>
    public KeyValueRevisionHistory? Revisions { get; set; }

    /// <summary>
    /// Revision number of the floor-boundary revision currently pinned in <see cref="Revisions"/>
    /// below the contiguous newest-N retention window, or -1 when no boundary is pinned. Maintained
    /// by the trim path so <see cref="TryGetRevisionAtOrBefore"/> can distinguish an authoritative
    /// in-memory hit (inside the contiguous window) from a hit on the pinned boundary, which may sit
    /// below revisions that were trimmed from memory and now live only on disk.
    /// </summary>
    public long FloorBoundaryRevision { get; set; } = -1;

    /// <summary>
    /// Exclusive upper bound of the snapshot range the pinned floor-boundary revision answers
    /// authoritatively: the smallest <see cref="KeyValueRevisionEntry.LastModified"/> among revisions
    /// above the boundary that were trimmed from the in-memory archive. Zero while no revision above
    /// the boundary has been trimmed (the boundary is still contiguous with the retention window).
    /// For a snapshot at-or-after this timestamp the true newest at-or-before revision may be one of
    /// the trimmed, disk-only revisions, so the boundary must not be served from memory.
    /// </summary>
    public HLCTimestamp FloorBoundaryCoverageEnd { get; set; }

    /// <summary>
    /// Transaction whose committed mutation most recently advanced this resident head through the
    /// archival apply path. This actor-local proof distinguishes a completed apply from a cache entry
    /// that merely happens to have matching revision metadata. It is intentionally transient; a
    /// disk-loaded entry instead uses its flushed revision plus durable receipt as apply proof.
    /// </summary>
    public HLCTimestamp LastAppliedTransactionId { get; set; }

    /// <summary>
    /// Newest committed head notification that could not apply because a live replication intent
    /// owned the entry's apply at delivery time. The coherence notification is single-shot; without
    /// this slot the deferral discards it, and the entry then serves a stale head to reads gated by
    /// a quorum-confirmed leadership check. Drained by the intent's completion/release, or by the
    /// first read or write that finds the blocking intent gone. Null when nothing is parked.
    /// </summary>
    public InvalidateOrApplyData? PendingCommittedHead
    {
        get => pendingCommittedHead;
        set
        {
            pendingCommittedHead = value;
            HeadChanged();
        }
    }

    /// <summary>
    /// Earliest <see cref="LastModified"/> of a head this entry superseded through a revision jump
    /// (a head advance that skipped committed revisions this entry never saw). Zero when no jump
    /// was recorded. Together with <see cref="ArchiveGapEnd"/> this bounds the union of all skipped
    /// windows: revisions inside a window exist only in the durable history, so an in-memory
    /// archive hit below <see cref="ArchiveGapEnd"/> is not authoritative for a snapshot above
    /// <see cref="ArchiveGapStart"/>.
    /// </summary>
    public HLCTimestamp ArchiveGapStart { get; set; }

    /// <summary>
    /// Latest <see cref="LastModified"/> of a jump-target head (see <see cref="ArchiveGapStart"/>).
    /// Zero when no jump was recorded.
    /// </summary>
    public HLCTimestamp ArchiveGapEnd { get; set; }

    /// <summary>
    /// Highest jump-target revision recorded (see <see cref="ArchiveGapStart"/>), or -1 when no
    /// jump was recorded. The skipped revisions' flush requests were enqueued before the jump
    /// applied, so once <see cref="FlushedRevision"/> reaches this value minus one the durable
    /// history answers for every skipped revision and the disk fallback is authoritative.
    /// </summary>
    public long ArchiveGapEndRevision { get; set; } = -1;

    /// <summary>
    /// Multiversion Concurrency Control (MVCC) values per TransactionId
    /// </summary>
    public KeyValueMvccTable? MvccEntries
    {
        get => mvccEntries;
        set
        {
            if (mvccEntries is not null && !ReferenceEquals(mvccEntries, value))
                mvccEntries.Owner = null;

            mvccEntries = value;

            if (value is not null)
                value.Owner = this;

            HeadChanged();
        }
    }

    /// <summary>
    /// Called by <see cref="MvccEntries"/> when an entry was added, replaced or removed, or when an entry's
    /// revision, stamp or staged state changed. The published record carries a copy of that state, so it is
    /// retracted and republished like a head change.
    /// </summary>
    internal void MvccChanged() => HeadChanged();

    /// <summary>
    /// Current state of the key
    /// </summary>
    public KeyValueState State
    {
        get => state;
        set
        {
            state = value;
            HeadChanged();
        }
    }

    /// <summary>
    /// Running byte estimate for this entry (excluding the key-length contribution).
    /// Initialized by <see cref="KeyValueContext.InsertStoreEntry"/> on first insertion and
    /// maintained incrementally by AdjustEstimatedEntryBytes / AdjustEntryValueBytes so that
    /// accounting lookups on the write path are O(1) instead of O(history).
    /// </summary>
    internal long CachedBytes;

    /// <summary>
    /// The store key this entry is filed under. Set by InsertStoreEntry; cleared on removal.
    /// Required so the LRU head-pop path can evict by key without a reverse store lookup.
    /// </summary>
    internal string? StoreKey;

    /// <summary>
    /// Intrusive doubly-linked LRU list — previous node (toward head / coldest).
    /// Null when this entry is the coldest in the actor or is not linked.
    /// </summary>
    internal KeyValueEntry? LruPrev;

    /// <summary>
    /// Intrusive doubly-linked LRU list — next node (toward tail / hottest).
    /// Null when this entry is the hottest in the actor or is not linked.
    /// </summary>
    internal KeyValueEntry? LruNext;

    /// <summary>
    /// Returns true when this entry's latest committed revision is not yet confirmed on disk and the
    /// entry is therefore ineligible for eviction. The single condition is that the revision counter
    /// is ahead of what the background writer has acknowledged flushing; a dirty entry stays pinned
    /// until that acknowledgement arrives, regardless of how much time has passed — evicting it early
    /// would drop the only cached copy of a committed-but-unflushed revision.
    /// Ephemeral entries always have FlushedRevision == Revision and return false.
    /// </summary>
    public bool IsDirty() => Revision > FlushedRevision;

    /// <summary>
    /// Finds the most recent archived revision whose <see cref="KeyValueRevisionEntry.LastModified"/>
    /// is at or before <paramref name="snapshot"/>. Used to serve a snapshot-isolated read when the
    /// current revision (<see cref="LastModified"/>) is newer than the reader's snapshot.
    ///
    /// Only the archived history is consulted (the caller checks the live revision first). Returns
    /// false when no revision ≤ the snapshot is retained — either the key did not exist at the
    /// snapshot, the relevant revision was already trimmed (best effort, bounded by retention), or
    /// the only in-memory candidate is the pinned floor-boundary revision and the snapshot falls
    /// inside the trimmed gap above it, where the true answer lives only on disk.
    /// </summary>
    public bool TryGetRevisionAtOrBefore(HLCTimestamp snapshot, out long revisionNumber, out KeyValueRevisionEntry revision)
    {
        revisionNumber = -1;
        revision = default;

        if (Revisions is null)
            return false;

        bool found = false;

        foreach ((long candidateNumber, KeyValueRevisionEntry candidate) in Revisions)
        {
            if (candidate.LastModified > snapshot)
                continue;

            // Revision numbers are monotonic with commit order, so the highest revision at or
            // before the snapshot is the visible one.
            if (!found || candidateNumber > revisionNumber)
            {
                revisionNumber = candidateNumber;
                revision = candidate;
                found = true;
            }
        }

        if (!found)
            return false;

        // The archive is not a contiguous newest-N suffix when a snapshot floor pins a boundary:
        // it is {boundary} ∪ {newest N}, with trimmed revisions between them living only on disk.
        // A hit on the boundary is therefore authoritative only for snapshots strictly older than
        // every revision trimmed above it; at or after that point one of the trimmed revisions may
        // be the true newest at-or-before, so report a miss and let the caller consult disk.
        if (revisionNumber == FloorBoundaryRevision
            && FloorBoundaryCoverageEnd != HLCTimestamp.Zero
            && snapshot.CompareTo(FloorBoundaryCoverageEnd) >= 0)
        {
            revisionNumber = -1;
            revision = default;
            return false;
        }

        // The archive is also non-contiguous across recorded head-jump windows: committed revisions
        // a jump skipped were never archived here and exist only in the durable history. A hit
        // below the window's end is authoritative only when no skipped revision can beat it — the
        // snapshot must sit at-or-below the window's start, or the hit at-or-above its end.
        // Otherwise report a miss so the caller consults the persisted revision history.
        if (ArchiveGapEndRevision >= 0
            && ArchiveGapEnd.CompareTo(revision.LastModified) > 0
            && snapshot.CompareTo(ArchiveGapStart) > 0)
        {
            revisionNumber = -1;
            revision = default;
            return false;
        }

        return true;
    }

    /// <summary>
    /// True when a snapshot read at <paramref name="snapshot"/> cannot yet trust the persisted
    /// revision history because a head jump skipped revisions whose flush requests are still
    /// queued. The skipped revisions were enqueued to the background writer before the jump
    /// applied, and flush acknowledgements advance <see cref="FlushedRevision"/> through them in
    /// order — once it covers everything below the jump target the durable history answers for the
    /// whole window. Callers fail closed (retry) instead of serving a possibly stale as-of row.
    /// </summary>
    public bool SnapshotAtRiskFromUnflushedGap(HLCTimestamp snapshot) =>
        ArchiveGapEndRevision >= 0
        && snapshot.CompareTo(ArchiveGapStart) > 0
        && FlushedRevision < ArchiveGapEndRevision - 1;

    /// <summary>
    /// A new entry holding a persisted row, for an actor to own: the persistence backend returns
    /// immutable rows, and the actor keeps its own mutable entry. Returns null for a null row.
    /// </summary>
    [return: NotNullIfNotNull(nameof(row))]
    public static KeyValueEntry? FromRow(ReadOnlyKeyValueEntry? row)
    {
        if (row is null)
            return null;

        return new()
        {
            Value = row.Value,
            Revision = row.Revision,
            Expires = row.Expires,
            LastUsed = row.LastUsed,
            LastModified = row.LastModified,
            State = row.State,
        };
    }

    /// <summary>The persisted fields of this entry as an immutable row.</summary>
    public ReadOnlyKeyValueEntry ToRow() => new(Value, Revision, Expires, LastUsed, LastModified, State);
}
