
using System.Collections.Concurrent;
using Kahuna.Server.KeyValues;
using Kahuna.Shared.KeyValue;
using Kahuna.Utils;
using Kommander.Time;

namespace Kahuna.Server.Tests;

/// <summary>
/// Verifies that KeyValueStoreAccounting constants are reasonably calibrated against
/// hand-computed 64-bit .NET managed object sizes. Estimates must fall within a stated
/// tolerance of the expected structural sizes; value bytes are charged 1:1 (exact).
///
/// Tolerance is ±60 %. The constants deliberately err on the side of over-counting
/// (earlier eviction) rather than under-counting, so the actual floor for over-counting
/// is not bounded below by the tolerance — only the upper bound matters for correctness
/// (we should not be charging 2x the real cost). The tolerance is intentionally wide
/// because the constants cover allocation patterns (initial capacity, struct alignment,
/// dictionary object fields) that vary slightly across .NET minor versions.
/// </summary>
public class TestKeyValueStoreAccountingCalibration
{
    // ---------------------------------------------------------------------------
    // Hand-computed structural sizes for the 64-bit .NET runtime
    // ---------------------------------------------------------------------------
    //
    // HLCTimestamp (readonly record struct): int N(4) + long L(8) + uint C(4) + padding = 24 bytes
    //   (measured via Unsafe.SizeOf; sequential layout pads the struct to 24)
    //
    // KeyValueMvccEntry (sealed class): 128 bytes on heap
    //   object header        16
    //   byte[]? Value ref     8
    //   HLCTimestamp Expires 24
    //   long Revision         8
    //   HLCTimestamp LastUsed 24
    //   HLCTimestamp LastMod  24
    //   KeyValueState (int)   4
    //   bool NoRevision + pad (packed by the runtime's auto class layout)
    //   StagedUnder ref       8
    //   Table ref             8
    //                      = 128 bytes on heap
    //
    // Dictionary<HLCTimestamp,KeyValueMvccEntry> slot in _entries[]:
    //   hashCode(4) + next(4) + key(HLCTimestamp=24) + value-ref(8) = 40 bytes
    //
    // KeyValueMvccTable + its Dictionary object + initial _buckets + _entries array headers (capacity ~4):
    //   table object         ~32
    //   dict object fields   ~96
    //   _buckets int[4]      ~32
    //   _entries header      ~16
    //                      = ~176 bytes base (we charge DictionaryOverheadBytes=192, ~9% over)
    //
    // KeyValueRevisionEntry (readonly record struct): measured 64 bytes
    //   byte[]? Value ref     8
    //   HLCTimestamp LastMod 24
    //   HLCTimestamp Expires 24
    //   KeyValueState (int)   4
    //   padding               4
    //                      = 64 bytes (stored inline in revision array slots)
    //
    // KeyValueRevisionHistory (sealed class, initial capacity 1):
    //   object header       16
    //   _items ref           8
    //   _count int           4
    //   padding              4
    //                      = 32 bytes object
    //   initial array[1]:  16 (header) + 1 × 72 (slot) = 88 bytes
    //   total at new()     = 120 bytes; we charge RevisionHistoryOverheadBytes(48) + per-slot(72) = 120
    //
    // (long, KeyValueRevisionEntry) slot in the history array:
    //   long key(8) + struct(64) = 72 bytes per slot

    private const double Tolerance = 0.60; // ±60 %

    private static void AssertWithinTolerance(long estimate, long expected, string label)
    {
        double ratio = (double)estimate / expected;
        Assert.True(
            ratio >= (1.0 - Tolerance) && ratio <= (1.0 + Tolerance),
            $"{label}: estimate={estimate} expected={expected} ratio={ratio:F2} (must be within ±{Tolerance:P0})");
    }

    // ---------------------------------------------------------------------------
    // Value bytes are charged 1:1 — assert exact, independent of structural overhead
    // ---------------------------------------------------------------------------

    [Fact]
    public void ValueBytes_ChargedExactly()
    {
        const string key = "k";
        byte[] value = new byte[1000];

        KeyValueEntry entryNoValue = new() { Value = null };
        KeyValueEntry entryWithValue = new() { Value = value };

        long withoutValue = KeyValueStoreAccounting.EstimateEntryBytes(key, entryNoValue);
        long withValue    = KeyValueStoreAccounting.EstimateEntryBytes(key, entryWithValue);

        Assert.Equal(value.Length, withValue - withoutValue);
    }

    // ---------------------------------------------------------------------------
    // MVCC dictionary overhead: DictionaryOverheadBytes charged once, then per-entry
    // ---------------------------------------------------------------------------

    [Fact]
    public void MvccDictionary_BaseOverhead_WithinTolerance()
    {
        // The DictionaryOverheadBytes constant should reflect the table object, the dict object and
        // the initial backing arrays. Hand-computed base: ~176 bytes (see header comment).
        const long handComputedBase = 176;
        AssertWithinTolerance(KeyValueStoreAccounting.DictionaryOverheadBytes, handComputedBase,
            "DictionaryOverheadBytes vs hand-computed dict+arrays base");
    }

    [Fact]
    public void MvccEntry_PerEntryOverhead_WithinTolerance()
    {
        const string key = "k";

        KeyValueEntry entryEmpty = new() { Value = null };
        KeyValueEntry entryOneMvcc = new() { Value = null };
        entryOneMvcc.MvccEntries = new();
        entryOneMvcc.MvccEntries[HLCTimestamp.Zero] = new KeyValueMvccEntry { Value = null };

        long baseBytes = KeyValueStoreAccounting.EstimateEntryBytes(key, entryEmpty);
        long oneEntry  = KeyValueStoreAccounting.EstimateEntryBytes(key, entryOneMvcc);
        long charged   = oneEntry - baseBytes; // DictionaryOverheadBytes + MvccEntryOverheadBytes

        // Hand-computed: table and dict base (176) + per-entry object+slot (128+40=168) = 344
        const long handComputed = 344;
        AssertWithinTolerance(charged, handComputed, "MVCC dict-base + one entry overhead");
    }

    [Fact]
    public void MvccEntry_SecondEntry_IncrementalCostWithinTolerance()
    {
        const string key = "k";

        KeyValueEntry entryOne = new() { Value = null };
        entryOne.MvccEntries = new();
        entryOne.MvccEntries[new HLCTimestamp(0, 1, 0)] = new KeyValueMvccEntry { Value = null };

        KeyValueEntry entryTwo = new() { Value = null };
        entryTwo.MvccEntries = new();
        entryTwo.MvccEntries[new HLCTimestamp(0, 1, 0)] = new KeyValueMvccEntry { Value = null };
        entryTwo.MvccEntries[new HLCTimestamp(0, 2, 0)] = new KeyValueMvccEntry { Value = null };

        long oneBytes = KeyValueStoreAccounting.EstimateEntryBytes(key, entryOne);
        long twoBytes = KeyValueStoreAccounting.EstimateEntryBytes(key, entryTwo);
        long marginal = twoBytes - oneBytes; // MvccEntryOverheadBytes only (no second dict charge)

        // Hand-computed: object(128) + slot(40) = 168
        const long handComputed = 168;
        AssertWithinTolerance(marginal, handComputed, "MVCC second-entry marginal cost");
    }

    // ---------------------------------------------------------------------------
    // Revision dictionary overhead
    // ---------------------------------------------------------------------------

    [Fact]
    public void RevisionEntry_PerEntryOverhead_WithinTolerance()
    {
        const string key = "k";

        KeyValueEntry entryEmpty = new() { Value = null };
        KeyValueEntry entryOneRev = new() { Value = null };
        entryOneRev.Revisions = new();
        entryOneRev.Revisions[1L] = new KeyValueRevisionEntry(null, HLCTimestamp.Zero, HLCTimestamp.Zero, KeyValueState.Set);

        long baseBytes = KeyValueStoreAccounting.EstimateEntryBytes(key, entryEmpty);
        long oneEntry  = KeyValueStoreAccounting.EstimateEntryBytes(key, entryOneRev);
        long charged   = oneEntry - baseBytes;

        // Hand-computed: RevisionHistoryOverheadBytes(48) + sizeof(long=8) + struct(64) = 120
        const long handComputed = 120;
        AssertWithinTolerance(charged, handComputed, "Revision history base + one entry overhead");
    }

    [Fact]
    public void RevisionEntry_SecondEntry_IncrementalCostWithinTolerance()
    {
        const string key = "k";

        KeyValueEntry entryOne = new() { Value = null };
        entryOne.Revisions = new();
        entryOne.Revisions[1L] = new KeyValueRevisionEntry(null, HLCTimestamp.Zero, HLCTimestamp.Zero, KeyValueState.Set);

        KeyValueEntry entryTwo = new() { Value = null };
        entryTwo.Revisions = new();
        entryTwo.Revisions[1L] = new KeyValueRevisionEntry(null, HLCTimestamp.Zero, HLCTimestamp.Zero, KeyValueState.Set);
        entryTwo.Revisions[2L] = new KeyValueRevisionEntry(null, HLCTimestamp.Zero, HLCTimestamp.Zero, KeyValueState.Set);

        long oneBytes = KeyValueStoreAccounting.EstimateEntryBytes(key, entryOne);
        long twoBytes = KeyValueStoreAccounting.EstimateEntryBytes(key, entryTwo);
        long marginal = twoBytes - oneBytes;

        // Hand-computed: array grows from cap 1 to cap 2, adding exactly one new 72-byte slot.
        // sizeof(long=8) + struct(64) = 72
        const long handComputed = 72;
        AssertWithinTolerance(marginal, handComputed, "Revision second-entry marginal cost");
    }

    // ---------------------------------------------------------------------------
    // IsOverStoreBudget consumes the same EstimateEntryBytes signal — verified by
    // the existing cluster tests; here we just confirm the accounting path exists.
    // ---------------------------------------------------------------------------

    // ---------------------------------------------------------------------------
    // Object sizes measured on the running runtime. A constant below its measured
    // object lets the budget under-count every resident key; these fail when a
    // field is added to the object and the constant is left as it was.
    // ---------------------------------------------------------------------------

    private const int MeasuredCalls = 1024;

    /// <summary>
    /// Bytes this thread allocates per call of <paramref name="allocate"/>, averaged over
    /// <see cref="MeasuredCalls"/> calls. The results are kept alive, so nothing is reclaimed in the window.
    /// </summary>
    private static long AllocatedBytesPerCall(Func<object> allocate)
    {
        object[] kept = new object[MeasuredCalls];
        kept[0] = allocate(); // compile the factory before the measured window

        long before = GC.GetAllocatedBytesForCurrentThread();
        for (int i = 0; i < kept.Length; i++)
            kept[i] = allocate();
        long after = GC.GetAllocatedBytesForCurrentThread();

        GC.KeepAlive(kept);
        return (after - before) / kept.Length;
    }

    /// <summary>
    /// Asserts that a constant covers its measured object and is not more than 1.6x it, the over-count
    /// bound of the other constants in this class.
    /// </summary>
    private static void AssertCovers(long constant, long measured, string label)
    {
        TestContext.Current.TestOutputHelper?.WriteLine($"{label}: constant={constant} measured={measured}");
        Assert.True(measured > 0, $"{label}: nothing was measured");
        Assert.True(constant >= measured, $"{label}: constant={constant} is below the measured size {measured}");
        Assert.True(constant <= measured * (1.0 + Tolerance), $"{label}: constant={constant} is far above the measured size {measured}");
    }

    [Fact]
    public void EntryOverhead_CoversTheMeasuredKeyValueEntry()
    {
        long measured = AllocatedBytesPerCall(static () => new KeyValueEntry());

        AssertCovers(KeyValueStoreAccounting.EntryOverheadBytes, measured, "KeyValueEntry");
    }

    [Fact]
    public void PublishedHeadObject_CoversTheMeasuredRecord()
    {
        long measured = AllocatedBytesPerCall(static () =>
            new PublishedHead(null, 1, HLCTimestamp.Zero, HLCTimestamp.Zero, KeyValueState.Set, lastUsedMs: 0));

        AssertCovers(KeyValueStoreAccounting.PublishedHeadObjectBytes, measured, "PublishedHead");
    }

    [Fact]
    public void PublishedHoldsObject_CoversTheMeasuredHolds()
    {
        long measured = AllocatedBytesPerCall(static () =>
            new PublishedHolds(writeIntentHeld: true, HLCTimestamp.Zero, mvccHeld: true, pins: null));

        AssertCovers(KeyValueStoreAccounting.PublishedHoldsObjectBytes, measured, "PublishedHolds");
    }

    [Theory]
    [InlineData(1)]
    [InlineData(4)]
    [InlineData(PublishedHead.MaxPins)]
    public void PinsArray_CoversTheMeasuredArray(int pins)
    {
        long measured = AllocatedBytesPerCall(() => new PublishedPin[pins]);

        AssertCovers(KeyValueStoreAccounting.ArrayObjectBytes + ((long)pins * KeyValueStoreAccounting.PublishedPinBytes), measured, $"PublishedPin[{pins}]");
    }

    [Fact]
    public void PublishedHeadTableSlot_CoversTheNodeAndABucket()
    {
        // A table sized past the measured keys never resizes in the window, so it allocates one node per key.
        ConcurrentDictionary<string, PublishedHead> table = new(concurrencyLevel: 1, capacity: MeasuredCalls * 4, StringComparer.Ordinal);
        PublishedHead head = new(null, 1, HLCTimestamp.Zero, HLCTimestamp.Zero, KeyValueState.Set, lastUsedMs: 0);
        string[] keys = new string[MeasuredCalls];
        for (int i = 0; i < keys.Length; i++)
            keys[i] = $"slot/{i:D5}";

        table["warm"] = head;
        table.TryRemove("warm", out _);

        long before = GC.GetAllocatedBytesForCurrentThread();
        foreach (string key in keys)
            table[key] = head;
        long node = (GC.GetAllocatedBytesForCurrentThread() - before) / keys.Length;

        // The bucket array holds a reference per bucket, at one to two buckets per record between resizes.
        long measured = node + (2L * IntPtr.Size);

        AssertCovers(KeyValueStoreAccounting.PublishedHeadTableSlotBytes, measured, "published-head table node and bucket");
    }

    [Fact]
    public void PublishedHeadBytes_ChargesTheRecordItsSlotAndItsHolds()
    {
        PublishedHead plain = new(new byte[100], 1, HLCTimestamp.Zero, HLCTimestamp.Zero, KeyValueState.Set, lastUsedMs: 0);
        long plainBytes = KeyValueStoreAccounting.PublishedHeadBytes(plain);

        // The value array is the entry's, so a record of a larger value costs the same.
        Assert.Equal(KeyValueStoreAccounting.PublishedHeadObjectBytes + KeyValueStoreAccounting.PublishedHeadTableSlotBytes, plainBytes);

        PublishedHead noPins = new(null, 1, HLCTimestamp.Zero, HLCTimestamp.Zero, KeyValueState.Set, lastUsedMs: 0,
            holds: new PublishedHolds(writeIntentHeld: false, HLCTimestamp.Zero, mvccHeld: true, pins: []));
        Assert.Equal(plainBytes + KeyValueStoreAccounting.PublishedHoldsObjectBytes, KeyValueStoreAccounting.PublishedHeadBytes(noPins));

        PublishedHead threePins = new(null, 1, HLCTimestamp.Zero, HLCTimestamp.Zero, KeyValueState.Set, lastUsedMs: 0,
            holds: new PublishedHolds(writeIntentHeld: false, HLCTimestamp.Zero, mvccHeld: true, pins: new PublishedPin[3]));
        Assert.Equal(
            plainBytes + KeyValueStoreAccounting.PublishedHoldsObjectBytes + KeyValueStoreAccounting.ArrayObjectBytes + (3 * KeyValueStoreAccounting.PublishedPinBytes),
            KeyValueStoreAccounting.PublishedHeadBytes(threePins));
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public void OrderedTreeSlot_CoversTheTreeAtItsFill(bool inOrder)
    {
        const int Keys = 32 * 1024;

        string[] keys = new string[Keys];
        for (int i = 0; i < keys.Length; i++)
            keys[i] = $"tree/{i:D6}";

        if (!inOrder)
            new Random(17).Shuffle(keys);

        KeyValueEntry value = new();
        BTree<string, KeyValueEntry> tree = new(KeyValueStore.DefaultOrder);

        long before = GC.GetAllocatedBytesForCurrentThread();
        foreach (string key in keys)
            tree.Insert(key, value);
        long measured = (GC.GetAllocatedBytesForCurrentThread() - before) / keys.Length;

        GC.KeepAlive(tree);
        TestContext.Current.TestOutputHelper?.WriteLine($"ordered tree, in order={inOrder}: constant={KeyValueStoreAccounting.OrderedTreeSlotBytes} measured={measured}");

        // Keys inserted in order leave every leaf half full, the fill the constant is charged at. Keys inserted in
        // random order fill the leaves more, so the constant covers them with room to spare.
        Assert.True(KeyValueStoreAccounting.OrderedTreeSlotBytes >= measured,
            $"ordered tree, in order={inOrder}: constant={KeyValueStoreAccounting.OrderedTreeSlotBytes} is below the measured {measured} bytes per key");

        if (inOrder)
            AssertCovers(KeyValueStoreAccounting.OrderedTreeSlotBytes, measured, "ordered tree slot, keys in order");
    }

    [Fact]
    public void EstimateEntryBytes_IncludesBothMvccAndRevisions()
    {
        const string key = "k";

        KeyValueEntry entryBoth = new() { Value = null };
        entryBoth.MvccEntries = new();
        entryBoth.MvccEntries[HLCTimestamp.Zero] = new KeyValueMvccEntry { Value = null };
        entryBoth.Revisions = new();
        entryBoth.Revisions[1L] = new KeyValueRevisionEntry(null, HLCTimestamp.Zero, HLCTimestamp.Zero, KeyValueState.Set);

        KeyValueEntry entryNeither = new() { Value = null };

        long diff = KeyValueStoreAccounting.EstimateEntryBytes(key, entryBoth)
                  - KeyValueStoreAccounting.EstimateEntryBytes(key, entryNeither);

        // Both dicts add their overheads — must be materially larger than zero.
        Assert.True(diff > 100, $"Expected MVCC+revision overhead >100 bytes, got {diff}");
    }
}
