namespace Kahuna.Server.KeyValues;

using Kommander.Time;

/// <summary>
/// Approximate in-memory footprint of a store entry for budget checks. Includes value bytes plus
/// per-entry revision and MVCC metadata so hot keys with large histories count toward
/// <see cref="Kahuna.Server.Configuration.KahunaConfiguration.MaxBytesPerActor"/>, the key's slots in the
/// store, and the key's published head record (<see cref="PublishedHeadBytes"/>).
///
/// <para>Constants are calibrated against 64-bit .NET managed-object sizes (object header 16 bytes,
/// Dictionary backing arrays at minimum capacity). <see cref="DictionaryOverheadBytes"/> covers the
/// dictionary object (~96 bytes) plus its lazily-allocated initial backing arrays (_buckets int[4]
/// ~32 bytes, _entries array header ~16 bytes), charged once on first Add. Per-entry costs capture
/// the full slot in the _entries array (hashCode + next + key + value/ref) plus any heap object for
/// reference-typed values. Value bytes are charged 1:1 via the callers; they dominate in real workloads
/// and are intentionally excluded from these structural constants.</para>
///
/// <para>In-place metadata growth between trim cycles is reconciled when collection trims survivors;
/// value-only mutations use <see cref="KeyValueContext.AdjustEntryValueBytes"/>.</para>
/// </summary>
internal static class KeyValueStoreAccounting
{
    /// <summary>
    /// Heap size of a <see cref="KeyValueEntry"/> object: header 16, 14 references 112, 7 <c>HLCTimestamp</c>
    /// fields 168, 7 <c>long</c> fields 56, and the state with the publish flag and padding 8. A field added to the
    /// entry changes the size; <c>TestKeyValueStoreAccountingCalibration</c> measures the object and fails when
    /// this constant is below it.
    /// </summary>
    public const int EntryOverheadBytes = 360;

    /// <summary>
    /// Per-key cost of the point-lookup hash index beside the ordered tree (<see cref="KeyValueStore"/>): one
    /// slot in the entries array (hash code 4 + next 4 + key ref 8 + value ref 8 = 24 bytes) plus one bucket
    /// (4 bytes), so 28 bytes at full load and up to twice that right after a resize. The key string is shared
    /// with the tree and is not charged again. Rounded up to bias toward earlier eviction.
    /// </summary>
    public const int PointIndexSlotBytes = 48;

    /// <summary>
    /// Per-key cost of the ordered tree (<see cref="KeyValueStore"/>, order <see cref="KeyValueStore.DefaultOrder"/>).
    /// A leaf is a node object (72 bytes) with a key array and a value array of 32 slots (280 bytes each), 632
    /// bytes in all. A leaf splits into two halves of 16 keys, and keys inserted in order (a load from the backend,
    /// a scan) leave every leaf at that fill: 40 bytes per key, plus about 3 for the interior nodes above the
    /// leaves. Keys inserted in random order fill leaves to about 70%, near 30 bytes per key. Charged at the
    /// half-full fill.
    /// </summary>
    public const int OrderedTreeSlotBytes = 44;

    /// <summary>
    /// Bytes charged per resident key outside the entry's own estimate: the key's characters, its slot in the
    /// ordered tree and its slot in the point-lookup index. Charged by <see cref="KeyValueContext.InsertStoreEntry"/>,
    /// reclaimed by <see cref="KeyValueContext.RemoveStoreEntry"/>, and projected by the collector when it sizes an
    /// eviction batch.
    /// </summary>
    public static long StoreKeyBytes(string key) => (key.Length * sizeof(char)) + OrderedTreeSlotBytes + PointIndexSlotBytes;

    /// <summary>
    /// Heap size of a <see cref="PublishedHead"/> object: header 16, the value, holds references 16, the revision,
    /// the head-since and last-used <c>long</c> fields 24, the expiry and commit stamps 48, the state and the
    /// retraction flag 8.
    /// </summary>
    internal const int PublishedHeadObjectBytes = 112;

    /// <summary>
    /// Per-record cost of the published-head table (<c>ConcurrentDictionary&lt;string, PublishedHead&gt;</c>): one
    /// node (header 16 + key, value and next references 24 + hash code 4, padded to 48 bytes) plus one bucket
    /// reference (8 bytes at full load, up to twice that after a resize). Charged at the larger bucket share.
    /// </summary>
    internal const int PublishedHeadTableSlotBytes = 64;

    /// <summary>
    /// Heap size of a <see cref="PublishedHolds"/> object: header 16, the pins reference 8, the write-intent owner
    /// stamp 24, the two flags and padding 8.
    /// </summary>
    internal const int PublishedHoldsObjectBytes = 56;

    /// <summary>Heap size of an array object with no elements: header 16 and length 8.</summary>
    internal const int ArrayObjectBytes = 24;

    /// <summary>Size of one <see cref="PublishedPin"/> array element: the transaction stamp 24 and the state, padded
    /// to 32.</summary>
    internal const int PublishedPinBytes = 32;

    /// <summary>
    /// Bytes a published head record costs while it is in its actor's table: the record, its table slot, and its
    /// holds with their pins array when it has them. The value array is the entry's own head value, charged with the
    /// entry, so it is not charged again. The actor charges a record when it enters the table and reclaims it when
    /// the record is replaced or removed (see <see cref="KeyValueContext.FlushHeadPublications"/>).
    /// </summary>
    internal static long PublishedHeadBytes(PublishedHead head)
    {
        long bytes = PublishedHeadObjectBytes + PublishedHeadTableSlotBytes;

        if (head.Holds is { } holds)
        {
            bytes += PublishedHoldsObjectBytes;

            // An empty pins array is the shared empty instance, not an allocation of the record.
            if (holds.Pins is { Length: > 0 } pins)
                bytes += ArrayObjectBytes + ((long)pins.Length * PublishedPinBytes);
        }

        return bytes;
    }

    /// <summary>
    /// Charged once when the first entry is added to <c>entry.MvccEntries</c> (a
    /// <see cref="KeyValueMvccTable"/> over a <c>Dictionary&lt;HLCTimestamp, KeyValueMvccEntry&gt;</c>). Covers
    /// the table object (~32 bytes), the Dictionary object (~96 bytes) and its lazily-allocated initial backing
    /// arrays at minimum capacity: _buckets int[4] (~32 bytes) and the _entries array object header (~16 bytes).
    /// Rounded up to err on the side of earlier eviction.
    /// </summary>
    internal const int DictionaryOverheadBytes = 192;

    /// <summary>
    /// Charged once when the first entry is added to <c>entry.Revisions</c>
    /// (<see cref="KeyValueRevisionHistory"/>): the object header (16 bytes) plus the
    /// <c>_items</c> ref (8 bytes) plus <c>_count</c> int (4 bytes) plus padding (4 bytes) = 32
    /// bytes for the object, plus the initial <c>(long, KeyValueRevisionEntry)[1]</c> array header
    /// (16 bytes) = 48 bytes. The single slot in the initial array is charged separately via
    /// <see cref="RevisionEntryOverheadBytes"/>. Per-entry charging counts only occupied slots, so a
    /// history caught mid-doubling under-counts its empty backing-array capacity by at most one slot
    /// per occupied slot; this is bounded (n ≤ 17 → &lt; ~1.1 KB) and dominated by value bytes.
    /// </summary>
    internal const int RevisionHistoryOverheadBytes = 48;

    /// <summary>
    /// Per-slot cost in a <see cref="KeyValueRevisionHistory"/> beyond the long key itself
    /// (charged separately as <c>sizeof(long)</c>). Each slot in the internal
    /// <c>(long Key, KeyValueRevisionEntry Value)[]</c> array is 72 bytes: 8 bytes for the long key
    /// plus the 64-byte inline <c>KeyValueRevisionEntry</c> struct
    /// (Value ref 8 + LastModified HLCTimestamp 24 + Expires HLCTimestamp 24 + State 4 + padding 4).
    /// We charge the 64 non-key bytes here; the 8-byte key is charged via <c>sizeof(long)</c> at
    /// call sites. The Value byte array's referent is charged separately via value.Length, but its
    /// 8-byte reference field is real slot memory and stays counted in the struct.
    /// (HLCTimestamp measures 24 bytes: int N + long L + uint C + padding.)
    /// </summary>
    internal const int RevisionEntryOverheadBytes = 64;

    /// <summary>
    /// Per-entry cost in a <c>Dictionary&lt;HLCTimestamp, KeyValueMvccEntry&gt;</c>: the slot in
    /// the _entries array (hashCode 4 + next 4 + key HLCTimestamp 24 + value-ref 8 = 40 bytes)
    /// plus the <c>KeyValueMvccEntry</c> heap object (128 bytes: header 16 + Value-ref 8 +
    /// Expires 24 + Revision 8 + LastUsed 24 + LastModified 24 + State 4 + NoRevision 1 + StagedUnder-ref 8 +
    /// Table-ref 8 + padding), for 168 bytes; rounded up to 176 to bias toward earlier eviction. The Value
    /// byte array itself is charged separately via snapshotValue.Length. (HLCTimestamp measures 24 bytes.)
    /// </summary>
    private const int MvccEntryOverheadBytes = 176;

    /// <summary>
    /// Heap cost of a parked <see cref="InvalidateOrApplyData"/> record beyond its Value bytes:
    /// object header 16 + Value/HydratedEntry refs 16 + three HLCTimestamps 72 + Revision 8 +
    /// PartitionId/State 8 + four bools 4 + padding, rounded up to 128 to bias toward earlier
    /// eviction. The Value byte array's length is charged separately at the park site.
    /// </summary>
    internal const int PendingCommittedHeadOverheadBytes = 128;

    /// <summary>
    /// Bytes charged for a head notification parked on an entry (see
    /// <see cref="KeyValueEntry.PendingCommittedHead"/>), and reclaimed when it is drained or
    /// superseded.
    /// </summary>
    internal static long PendingCommittedHeadBytes(byte[]? parkedValue) =>
        PendingCommittedHeadOverheadBytes + (parkedValue?.Length ?? 0);

    /// <summary>
    /// Bytes charged when a new revision entry is archived into entry.Revisions.
    /// Pass historyJustCreated=true when entry.Revisions was null before this call, so the
    /// one-time <see cref="RevisionHistoryOverheadBytes"/> for the container object is charged.
    /// </summary>
    internal static long EstimateRevisionAddedBytes(bool historyJustCreated, byte[]? archivedValue)
    {
        long bytes = sizeof(long) + RevisionEntryOverheadBytes + (archivedValue?.Length ?? 0);
        if (historyJustCreated)
            bytes += RevisionHistoryOverheadBytes;
        return bytes;
    }

    /// <summary>
    /// Bytes to reclaim when a single revision entry is removed from entry.Revisions.
    /// Pass historyNowEmpty=true when the history is empty after this removal,
    /// so the one-time <see cref="RevisionHistoryOverheadBytes"/> charged on first add is also reclaimed.
    /// </summary>
    internal static long EstimateRevisionRemovedBytes(bool historyNowEmpty, byte[]? archivedValue)
    {
        long bytes = sizeof(long) + RevisionEntryOverheadBytes + (archivedValue?.Length ?? 0);
        if (historyNowEmpty)
            bytes += RevisionHistoryOverheadBytes;
        return bytes;
    }

    /// <summary>
    /// Bytes charged when a new MVCC entry is added to entry.MvccEntries.
    /// Pass dictionaryJustCreated=true when entry.MvccEntries was null/empty before this call.
    /// </summary>
    internal static long MvccEntryAddedBytes(bool dictionaryJustCreated, byte[]? snapshotValue)
    {
        long bytes = MvccEntryOverheadBytes + (snapshotValue?.Length ?? 0);
        if (dictionaryJustCreated)
            bytes += DictionaryOverheadBytes;
        return bytes;
    }

    /// <summary>
    /// Bytes to reclaim when a single MVCC entry is removed from entry.MvccEntries.
    /// Pass dictionaryNowEmpty=true when the dictionary is empty after this removal,
    /// so the one-time DictionaryOverheadBytes charged on first add is also reclaimed.
    /// </summary>
    internal static long MvccEntryRemovedBytes(bool dictionaryNowEmpty, byte[]? snapshotValue)
    {
        long bytes = MvccEntryOverheadBytes + (snapshotValue?.Length ?? 0);
        if (dictionaryNowEmpty)
            bytes += DictionaryOverheadBytes;
        return bytes;
    }

    public static long EstimateEntryBytes(string key, KeyValueEntry entry)
    {
        long bytes = (key.Length * sizeof(char)) + (entry.Value?.Length ?? 0) + EntryOverheadBytes;
        bytes += EstimateRevisionBytes(entry.Revisions);
        bytes += EstimateMvccBytes(entry.MvccEntries);
        return bytes;
    }

    private static long EstimateRevisionBytes(KeyValueRevisionHistory? revisions)
    {
        if (revisions is null || revisions.Count == 0)
            return 0;

        long bytes = RevisionHistoryOverheadBytes;

        foreach (KeyValuePair<long, KeyValueRevisionEntry> kv in revisions)
            bytes += sizeof(long) + RevisionEntryOverheadBytes + (kv.Value.Value?.Length ?? 0);

        return bytes;
    }

    private static long EstimateMvccBytes(KeyValueMvccTable? mvccEntries)
    {
        if (mvccEntries is null || mvccEntries.Count == 0)
            return 0;

        long bytes = DictionaryOverheadBytes;

        foreach (KeyValueMvccEntry mvccEntry in mvccEntries.Values)
            bytes += MvccEntryOverheadBytes + (mvccEntry.Value?.Length ?? 0);

        return bytes;
    }
}
