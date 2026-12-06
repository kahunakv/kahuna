
/**
 * This file is part of Kahuna
 *
 * For the full copyright and license information, please view the LICENSE.txt
 * file that was distributed with this source code.
 */

using Kahuna.Server.KeyValues.Ranges;
using Kommander.Time;

namespace Kahuna.Server.Tests;

/// <summary>
/// Pure unit tests for <see cref="RangeSplitPolicy.ComputeSplitKey"/> —
/// both the count-based (original) path and the write-centroid path.
/// No cluster, no actors, no I/O.
/// </summary>
public sealed class TestRangeSplitPolicy
{
    // ── helpers ──────────────────────────────────────────────────────────────

    private static IReadOnlyList<(string Key, HLCTimestamp LastModified)> MakeSample(
        int count, string prefix = "k")
    {
        var list = new List<(string, HLCTimestamp)>(count);
        for (int i = 0; i < count; i++)
            list.Add(($"{prefix}{i:D4}", HLCTimestamp.Zero));
        return list;
    }

    // ── count-based path (backward compat) ────────────────────────────────────

    [Fact]
    public void CountPath_BelowThreshold_ReturnsNull()
    {
        var sample = MakeSample(50);
        Assert.Null(RangeSplitPolicy.ComputeSplitKey(sample, threshold: 100, minRangeSize: 10));
    }

    [Fact]
    public void CountPath_AboveThreshold_ReturnsSplitKey()
    {
        var sample = MakeSample(200);
        string? key = RangeSplitPolicy.ComputeSplitKey(sample, threshold: 100, minRangeSize: 10);
        Assert.NotNull(key);
        // Median of 200 is at index 100.
        Assert.Equal("k0100", key);
    }

    [Fact]
    public void CountPath_TooSmallForTwoHalves_ReturnsNull()
    {
        var sample = MakeSample(15);
        // threshold = 10, minRangeSize = 10 → needs at least 20 keys
        Assert.Null(RangeSplitPolicy.ComputeSplitKey(sample, threshold: 10, minRangeSize: 10));
    }

    // ── write-centroid path ──────────────────────────────────────────────────

    [Fact]
    public void WriteCentroid_NullFrequency_FallsBackToMedian()
    {
        var sample = MakeSample(100);
        string? key = RangeSplitPolicy.ComputeSplitKey(
            sample, threshold: 50, minRangeSize: 5, writeFrequency: null, out double imbalance);
        Assert.NotNull(key);
        Assert.Equal(0, imbalance); // count path sets achievableImbalance = 0
    }

    [Fact]
    public void WriteCentroid_EmptyFrequency_FallsBackToMedian()
    {
        var sample = MakeSample(100);
        var freq = new Dictionary<string, long>(); // empty
        string? key = RangeSplitPolicy.ComputeSplitKey(
            sample, threshold: 50, minRangeSize: 5, writeFrequency: freq, out double imbalance);
        Assert.NotNull(key);
        Assert.Equal(0, imbalance);
    }

    [Fact]
    public void WriteCentroid_UniformLoad_SplitsNearMedian()
    {
        // All 100 keys have the same write count → centroid ≈ median.
        var sample = MakeSample(100);
        var freq = sample.ToDictionary(e => e.Key, _ => 10L);

        string? key = RangeSplitPolicy.ComputeSplitKey(
            sample, threshold: 50, minRangeSize: 5, writeFrequency: freq, out double imbalance);

        Assert.NotNull(key);
        // With uniform weights the best split bisects writes as evenly as possible.
        // minRangeSize=5; the sweep starts at i=5 where leftSum = sum(weights[0..4]) = 5*10 = 50.
        // The sweep finds the split where |leftSum - rightSum| is minimised.
        // totalWrites = 1000; perfect balance = 500. leftSum reaches 500 at i=50.
        Assert.Equal("k0050", key);
        // Imbalance at a perfect split is exactly 0.5.
        Assert.InRange(imbalance, 0.49, 0.51);
    }

    [Fact]
    public void WriteCentroid_SkewedLoad_SplitsAtWriteCentroid()
    {
        // Keys k0000–k0079 have 1 write each; keys k0080–k0099 have 100 writes each.
        // Total = 80 * 1 + 20 * 100 = 2_080. Centroid ≈ index where leftSum ≈ 1_040.
        // Left 80 keys contribute 80. First hot key at 80 adds 100 → leftSum = 180 still < 1040.
        // We need to sweep deeper into the hot tail. Let's verify the result is past index 80.
        var sample = MakeSample(100);
        var freq = new Dictionary<string, long>();
        for (int i = 0; i < 80; i++)
            freq[$"k{i:D4}"] = 1;
        for (int i = 80; i < 100; i++)
            freq[$"k{i:D4}"] = 100;

        string? key = RangeSplitPolicy.ComputeSplitKey(
            sample, threshold: 50, minRangeSize: 5, writeFrequency: freq, out double imbalance);

        Assert.NotNull(key);
        // The centroid must be past k0079 because that's where the load lives.
        int idx = sample.ToList().IndexOf(sample.First(e => e.Key == key));
        Assert.True(idx > 80, $"Expected split index > 80, got {idx} ({key})");
        // The best achievable imbalance for this skewed distribution should be > 0.5.
        Assert.InRange(imbalance, 0.5, 1.0);
    }

    [Fact]
    public void WriteCentroid_AllWritesOnOneKey_ReportsHighImbalance()
    {
        // All writes on a single key — the range is effectively indivisible.
        var sample = MakeSample(100);
        var freq = new Dictionary<string, long> { ["k0050"] = 999 };

        string? key = RangeSplitPolicy.ComputeSplitKey(
            sample, threshold: 50, minRangeSize: 5, writeFrequency: freq, out double imbalance);

        // A split key is still returned (the policy doesn't refuse here — the caller applies the indivisibility guard).
        Assert.NotNull(key);
        // The imbalance must be very high because one key holds all the writes.
        Assert.True(imbalance > 0.9, $"Expected imbalance > 0.9, got {imbalance:F3}");
    }

    [Fact]
    public void WriteCentroid_DecayResidueHistogram_FallsBackToMedian()
    {
        // A histogram left over after Decay() can cover only a sliver of the range: keys the
        // replicator happened to record more than once survive halving while every once-written
        // key is forgotten. Here 7 residue entries sit at the bottom of a 20-key uniformly
        // written range. Bisecting them would pull the split key to index 3 (left=3/right=17);
        // the weak-signal guard (totalWrites < sample.Count) must reject the histogram and
        // fall back to the count-based median instead.
        var sample = MakeSample(20);
        var freq = new Dictionary<string, long>();
        for (int i = 0; i < 7; i++)
            freq[$"k{i:D4}"] = 1;

        string? key = RangeSplitPolicy.ComputeSplitKey(
            sample, threshold: 10, minRangeSize: 2, writeFrequency: freq, out double imbalance);

        Assert.Equal("k0010", key); // median of 20, not the residue centroid k0003
        Assert.Equal(0, imbalance); // count path — indivisibility guard must not fire
    }

    [Fact]
    public void WriteCentroid_OneWritePerSampledKey_UsesCentroid()
    {
        // Exactly one write per sampled key is the guard boundary: the histogram covers the
        // whole sample, so the centroid path applies and bisects the uniform weights.
        var sample = MakeSample(20);
        var freq = sample.ToDictionary(e => e.Key, _ => 1L);

        string? key = RangeSplitPolicy.ComputeSplitKey(
            sample, threshold: 10, minRangeSize: 2, writeFrequency: freq, out double imbalance);

        Assert.Equal("k0010", key);
        Assert.InRange(imbalance, 0.49, 0.51);
    }

    [Fact]
    public void WriteCentroid_BelowThreshold_ReturnsNull()
    {
        var sample = MakeSample(20);
        var freq = sample.ToDictionary(e => e.Key, _ => 5L);
        string? key = RangeSplitPolicy.ComputeSplitKey(
            sample, threshold: 50, minRangeSize: 5, writeFrequency: freq, out _);
        Assert.Null(key);
    }

    [Fact]
    public void WriteCentroid_BelowMinRangeSize_ReturnsNull()
    {
        // 15 keys, threshold=10, minRangeSize=10 → need 20 minimum
        var sample = MakeSample(15);
        var freq = sample.ToDictionary(e => e.Key, _ => 1L);
        string? key = RangeSplitPolicy.ComputeSplitKey(
            sample, threshold: 10, minRangeSize: 10, writeFrequency: freq, out _);
        Assert.Null(key);
    }

    // ── KeyWriteFrequencyTracker unit tests ──────────────────────────────────

    [Fact]
    public void Tracker_RecordAndSnapshot()
    {
        var tracker = new KeyWriteFrequencyTracker();
        tracker.RecordWrite("a");
        tracker.RecordWrite("a");
        tracker.RecordWrite("b");

        IReadOnlyDictionary<string, long> snap = tracker.GetSnapshot();
        Assert.Equal(2L, snap["a"]);
        Assert.Equal(1L, snap["b"]);
    }

    [Fact]
    public void Tracker_Decay_HalvesCounts()
    {
        var tracker = new KeyWriteFrequencyTracker();
        tracker.RecordWrite("a");
        tracker.RecordWrite("a");
        tracker.RecordWrite("a");
        tracker.RecordWrite("a"); // count = 4

        tracker.Decay(); // count = 2

        IReadOnlyDictionary<string, long> snap = tracker.GetSnapshot();
        Assert.Equal(2L, snap["a"]);
    }

    [Fact]
    public void Tracker_Decay_RemovesZeroEntries()
    {
        var tracker = new KeyWriteFrequencyTracker();
        tracker.RecordWrite("a"); // count = 1

        tracker.Decay(); // 1 >> 1 = 0 → removed

        Assert.True(tracker.IsEmpty);
    }

    [Fact]
    public void Tracker_Clear_WipesAllEntries()
    {
        var tracker = new KeyWriteFrequencyTracker();
        tracker.RecordWrite("a");
        tracker.RecordWrite("b");
        tracker.Clear();
        Assert.True(tracker.IsEmpty);
    }

    [Fact]
    public void Tracker_MoveRangeTo_MovesOnlyTheKeysOfTheKeySpaceInTheBounds()
    {
        var tracker = new KeyWriteFrequencyTracker();

        // Key space "s" around the split key "s/k0050".
        tracker.RecordWrite("s/k0010");
        tracker.RecordWrite("s/k0050");
        tracker.RecordWrite("s/k0090");
        tracker.RecordWrite("s/k0090");
        tracker.RecordWrite("s/k0200");

        // Other key spaces: "s/c" and "r" sort below the split key, "s/x" and "t" above it.
        tracker.RecordWrite("s/c/k1");
        tracker.RecordWrite("r/k1");
        tracker.RecordWrite("s/x/k1");
        tracker.RecordWrite("t/k1");

        var target = new KeyWriteFrequencyTracker();
        target.RecordWrite("s/k0090");

        // A null end is the end of key space "s", not of every key.
        tracker.MoveRangeTo(target, "s", "s/k0050", null);

        IReadOnlyDictionary<string, long> kept = tracker.GetSnapshot();
        IReadOnlyDictionary<string, long> moved = target.GetSnapshot();

        Assert.Equal(["r/k1", "s/c/k1", "s/k0010", "s/x/k1", "t/k1"], kept.Keys.Order(StringComparer.Ordinal));
        Assert.Equal(["s/k0050", "s/k0090", "s/k0200"], moved.Keys.Order(StringComparer.Ordinal));

        // The moved counts add to the counts the target already held.
        Assert.Equal(3, moved["s/k0090"]);
        Assert.Equal(1, moved["s/k0050"]);
        Assert.Equal(5, tracker.Count);
        Assert.Equal(3, target.Count);
    }

    [Fact]
    public void Tracker_MoveRangeTo_StopsAtTheEndKey()
    {
        var tracker = new KeyWriteFrequencyTracker();
        tracker.RecordWrite("s/k0010");
        tracker.RecordWrite("s/k0050");
        tracker.RecordWrite("s/k0090");
        tracker.RecordWrite("s/k0100");

        var target = new KeyWriteFrequencyTracker();
        tracker.MoveRangeTo(target, "s", "s/k0050", "s/k0100");

        Assert.Equal(["s/k0010", "s/k0100"], tracker.GetSnapshot().Keys.Order(StringComparer.Ordinal));
        Assert.Equal(["s/k0050", "s/k0090"], target.GetSnapshot().Keys.Order(StringComparer.Ordinal));
    }

    // ── Indivisibility guard (policy layer) ──────────────────────────────────

    [Fact]
    public void HighImbalance_MeetsThreshold_IsIndivisible()
    {
        // All writes on one key → achievableImbalance close to 1.0.
        // The trigger guards: if achievableImbalance >= loadImbalanceMax (0.8) → refuse.
        var sample = MakeSample(100);
        var freq   = new Dictionary<string, long> { ["k0050"] = 999 };

        RangeSplitPolicy.ComputeSplitKey(
            sample, threshold: 50, minRangeSize: 5, writeFrequency: freq, out double imbalance);

        // Guard condition (applied in trigger, verified here at policy level):
        //   loadImbalanceMax = 0.8, achievableImbalance ≈ 0.999 → indivisible
        const double loadImbalanceMax = 0.8;
        Assert.True(imbalance > 0 && imbalance >= loadImbalanceMax,
            $"Expected imbalance > 0 and >= {loadImbalanceMax}, got {imbalance:F3}");
    }

    [Fact]
    public void BalancedLoad_BelowMax_IsNotIndivisible()
    {
        // Uniform writes → achievableImbalance ≈ 0.5, below any reasonable loadImbalanceMax.
        var sample = MakeSample(100);
        var freq   = sample.ToDictionary(e => e.Key, _ => 10L);

        RangeSplitPolicy.ComputeSplitKey(
            sample, threshold: 50, minRangeSize: 5, writeFrequency: freq, out double imbalance);

        // With uniform weights the best split is near 0.5 — well below 0.8.
        const double loadImbalanceMax = 0.8;
        Assert.True(imbalance < loadImbalanceMax,
            $"Expected imbalance < {loadImbalanceMax}, got {imbalance:F3}");
    }

    [Fact]
    public void ColdHistogram_ZeroImbalance_GuardDoesNotApply()
    {
        // Cold histogram (null writeFrequency) → achievableImbalance == 0.
        // The trigger guard requires achievableImbalance > 0, so a cold histogram never
        // triggers the indivisibility refusal.
        var sample = MakeSample(100);

        RangeSplitPolicy.ComputeSplitKey(
            sample, threshold: 50, minRangeSize: 5, writeFrequency: null, out double imbalance);

        Assert.Equal(0, imbalance); // count path, guard must not fire
    }

    // ── Concentration probe for ranges too small to divide ───────────────────
    //
    // These samples are all below 2 * minRangeSize for any realistic minRangeSize, the state
    // in which ComputeSplitKey returns null before its imbalance guard runs. The probe is what
    // lets the load branch still report an indivisible refusal there.

    [Fact]
    public void TooSmallRange_AllWritesOnOneKey_IsConcentrated()
    {
        var sample = MakeSample(12);
        var freq   = new Dictionary<string, long> { ["k0005"] = 500 };

        Assert.True(RangeSplitPolicy.HasIndivisibleWriteConcentration(
            sample, freq, imbalanceMax: 0.8, out double topShare));
        Assert.Equal(1.0, topShare);
    }

    [Fact]
    public void TooSmallRange_DominantKeyOverWarmBackground_IsConcentrated()
    {
        // 11 background keys with one write each, plus a hot key: the shape a post-split hot
        // child inherits from its filtered tracker.
        var sample = MakeSample(12);
        var freq   = sample.ToDictionary(e => e.Key, _ => 1L);
        freq["k0005"] = 400;

        Assert.True(RangeSplitPolicy.HasIndivisibleWriteConcentration(
            sample, freq, imbalanceMax: 0.8, out double topShare));
        Assert.True(topShare > 0.9, $"Expected topShare > 0.9, got {topShare:F3}");
    }

    [Fact]
    public void TooSmallRange_ShareBelowMax_IsNotConcentrated()
    {
        // 40 hot writes over 11 background writes is a 0.784 share — just under the 0.8
        // ceiling, so the range is small and warm but not yet indivisible.
        var sample = MakeSample(12);
        var freq   = sample.ToDictionary(e => e.Key, _ => 1L);
        freq["k0005"] = 40;

        Assert.False(RangeSplitPolicy.HasIndivisibleWriteConcentration(
            sample, freq, imbalanceMax: 0.8, out double topShare));
        Assert.True(topShare is > 0.7 and < 0.8, $"Expected topShare just below 0.8, got {topShare:F3}");
    }

    [Fact]
    public void TooSmallRange_UniformWrites_IsNotConcentrated()
    {
        var sample = MakeSample(12);
        var freq   = sample.ToDictionary(e => e.Key, _ => 10L);

        Assert.False(RangeSplitPolicy.HasIndivisibleWriteConcentration(
            sample, freq, imbalanceMax: 0.8, out _));
    }

    [Fact]
    public void TooSmallRange_ColdHistogram_IsNotConcentrated()
    {
        var sample = MakeSample(12);

        Assert.False(RangeSplitPolicy.HasIndivisibleWriteConcentration(
            sample, null, imbalanceMax: 0.8, out _));
        Assert.False(RangeSplitPolicy.HasIndivisibleWriteConcentration(
            sample, new Dictionary<string, long>(), imbalanceMax: 0.8, out _));
    }

    [Fact]
    public void TooSmallRange_WeakSignal_IsNotConcentrated()
    {
        // Fewer recorded writes than sampled keys is decay residue, not load — the same bar
        // the centroid path applies before trusting a histogram.
        var sample = MakeSample(12);
        var freq   = new Dictionary<string, long> { ["k0005"] = 5 };

        Assert.False(RangeSplitPolicy.HasIndivisibleWriteConcentration(
            sample, freq, imbalanceMax: 0.8, out double topShare));
        Assert.Equal(0, topShare);
    }

    [Fact]
    public void TooSmallRange_OutOfRangeResidue_IsIgnored()
    {
        // A tracker can briefly carry entries beyond the range's bounds after a split; only
        // the sampled keys' writes may count toward the concentration decision.
        var sample = MakeSample(12);
        var freq   = new Dictionary<string, long> { ["k0005"] = 500, ["z9999"] = 10_000 };

        Assert.True(RangeSplitPolicy.HasIndivisibleWriteConcentration(
            sample, freq, imbalanceMax: 0.8, out double topShare));
        Assert.Equal(1.0, topShare);
    }

    [Fact]
    public void TooSmallRange_DisabledCeilingOrEmptySample_ProbeDoesNotApply()
    {
        var sample = MakeSample(12);
        var freq   = new Dictionary<string, long> { ["k0005"] = 500 };

        Assert.False(RangeSplitPolicy.HasIndivisibleWriteConcentration(
            sample, freq, imbalanceMax: 0, out _));
        Assert.False(RangeSplitPolicy.HasIndivisibleWriteConcentration(
            MakeSample(0), freq, imbalanceMax: 0.8, out _));
    }

    // ── a sample with a stride ───────────────────────────────────────────────

    /// <summary>
    /// The split-key rule as it was before the policy took a key count and a stride, kept here as the reference
    /// that a sample of every key (stride 1) must match. Valid for a minimum child size of at least 1.
    /// </summary>
    private static string? ReferenceSplitKey(
        IReadOnlyList<(string Key, HLCTimestamp LastModified)> sample, int threshold, int minRangeSize,
        IReadOnlyDictionary<string, long>? writeFrequency, out double achievableImbalance)
    {
        achievableImbalance = 0;
        int n = sample.Count;

        if (n < threshold || n < 2 * minRangeSize)
            return null;

        if (writeFrequency is { Count: > 0 })
        {
            long[] weights = new long[n];
            long total = 0;
            for (int i = 0; i < n; i++)
            {
                weights[i] = writeFrequency.TryGetValue(sample[i].Key, out long w) ? w : 0;
                total += weights[i];
            }

            if (total >= n)
            {
                long left = 0;
                for (int j = 0; j < minRangeSize; j++)
                    left += weights[j];

                long bestDiff = long.MaxValue;
                int best = -1;
                for (int i = minRangeSize; i <= n - minRangeSize; i++)
                {
                    long diff = Math.Abs(left - (total - left));
                    if (diff < bestDiff)
                    {
                        bestDiff = diff;
                        best = i;
                    }

                    left += weights[i];
                }

                if (best > 0 && best < n)
                {
                    long bestLeft = 0;
                    for (int i = 0; i < best; i++)
                        bestLeft += weights[i];

                    achievableImbalance = (double)Math.Max(bestLeft, total - bestLeft) / total;
                    return sample[best].Key;
                }
            }
        }

        int index = (int)Math.Round(n * (RangeSplitPolicy.IsMonotonicAppend(sample) ? 75 : 50) / 100.0);
        index = Math.Clamp(index, minRangeSize, n - minRangeSize);

        return index <= 0 || index >= n ? null : sample[index].Key;
    }

    [Fact]
    public void StrideOne_GivesTheSameKeyAsTheRuleBeforeTheStride()
    {
        Random random = new(20261129);

        for (int round = 0; round < 5_000; round++)
        {
            int count = random.Next(0, 160);
            int threshold = random.Next(0, 120);
            int minRangeSize = random.Next(1, 40);
            bool appendShaped = random.Next(3) == 0;

            var sample = new List<(string Key, HLCTimestamp LastModified)>(count);
            for (int i = 0; i < count; i++)
                sample.Add(($"k{i:D4}", new HLCTimestamp(0, appendShaped ? i : random.Next(1_000), 0)));

            Dictionary<string, long>? frequency = random.Next(4) switch
            {
                0 => null,
                1 => new Dictionary<string, long>(),
                2 => sample.ToDictionary(s => s.Key, _ => (long)random.Next(0, 20)),
                _ => sample.Count == 0 ? new Dictionary<string, long>() : new Dictionary<string, long> { [sample[random.Next(sample.Count)].Key] = 10_000 }
            };

            string? expected = ReferenceSplitKey(sample, threshold, minRangeSize, frequency, out double expectedImbalance);
            string? actual = RangeSplitPolicy.ComputeSplitKey(sample, sample.Count, stride: 1, threshold, minRangeSize, frequency, out double actualImbalance);

            Assert.Equal(expected, actual);
            Assert.Equal(expectedImbalance, actualImbalance);

            // A key sample that holds every key, with each key's write count added, gives the same key.
            RangeKeySample keySample = new(capacity: 4096, initialCapacity: count);
            foreach ((string key, HLCTimestamp lastModified) in sample)
                keySample.Add(key, lastModified, frequency is not null && frequency.TryGetValue(key, out long writes) ? writes : 0);

            string? fromKeySample = RangeSplitPolicy.ComputeSplitKey(keySample, threshold, minRangeSize, out double keySampleImbalance);

            Assert.Equal(expected, fromKeySample);
            Assert.Equal(expectedImbalance, keySampleImbalance);
        }
    }

    /// <summary>
    /// 10,000 keys, each written once, sampled every fourth key. <paramref name="hotWrites"/> more writes go to each of
    /// the keys at positions 7,001 to 7,003, which the sample does not hold: they are in the keys of entry 1,750.
    /// </summary>
    private static (RangeKeySample Sample, Dictionary<string, long> Frequency) StridedSampleWithHotKeysBetweenEntries(long baseWrites, long hotWrites)
    {
        Dictionary<string, long> frequency = new(StringComparer.Ordinal);
        RangeKeySample sample = new(capacity: 4096, initialCapacity: 0);

        for (int i = 0; i < 10_000; i++)
        {
            string key = $"k{i:D5}";
            long writes = baseWrites + (i is >= 7_001 and <= 7_003 ? hotWrites : 0);

            if (writes > 0)
                frequency[key] = writes;

            // A shuffled write order, so the count path takes the median.
            sample.Add(key, new HLCTimestamp(0, i * 7919 % 10_007, 0), writes);
        }

        Assert.Equal(4, sample.Stride);
        Assert.Equal(2_500, sample.Entries.Count);
        Assert.Equal("k07000", sample.Entries[1_750].Key);

        return (sample, frequency);
    }

    [Fact]
    public void StridedKeySample_CountsTheWritesOfKeysBetweenTheEntries()
    {
        // 10,000 writes over the range and 30,000 on three keys between two entries: the split goes just before
        // them, at the key at position 7,000, which leaves 7,000 writes on the left and 33,000 on the right.
        (RangeKeySample sample, Dictionary<string, long> frequency) = StridedSampleWithHotKeysBetweenEntries(baseWrites: 1, hotWrites: 10_000);

        Assert.Equal("k07000", RangeSplitPolicy.ComputeSplitKey(sample, threshold: 1_000, minRangeSize: 10, out double imbalance));
        Assert.Equal(33_000.0 / 40_000, imbalance);

        // A map lookup of the sampled keys sees one write on each of them and none of the hot writes: the median.
        Assert.Equal("k05000", RangeSplitPolicy.ComputeSplitKey(sample.Entries, sample.KeyCount, sample.Stride, threshold: 1_000, minRangeSize: 10, frequency, out double sampledOnly));
        Assert.Equal(0.5, sampledOnly);
    }

    [Fact]
    public void StridedKeySample_AllWritesOnAKeyBetweenTwoEntries_ReportsTheImbalance()
    {
        // Every write is on keys the sample does not hold. The key sample still reports that one side of any split
        // takes all of them, so the indivisibility guard can refuse the split.
        (RangeKeySample sample, Dictionary<string, long> frequency) = StridedSampleWithHotKeysBetweenEntries(baseWrites: 0, hotWrites: 5_000);

        Assert.NotNull(RangeSplitPolicy.ComputeSplitKey(sample, threshold: 1_000, minRangeSize: 10, out double imbalance));
        Assert.Equal(1.0, imbalance);

        // A map lookup of the sampled keys finds no writes, takes the count path and reports no imbalance.
        Assert.Equal("k05000", RangeSplitPolicy.ComputeSplitKey(sample.Entries, sample.KeyCount, sample.Stride, threshold: 1_000, minRangeSize: 10, frequency, out double sampledOnly));
        Assert.Equal(0, sampledOnly);
    }

    [Fact]
    public void StridedSample_ComparesTheThresholdWithTheKeyCount_NotTheEntries()
    {
        // 10,000 keys, every fourth one sampled: 2,500 entries, below a threshold of 9,000 entries but not keys.
        RangeKeySample sample = new(capacity: 4096, initialCapacity: 0);
        for (int i = 0; i < 10_000; i++)
            sample.Add($"k{i:D5}", new HLCTimestamp(0, i * 7919 % 10_007, 0));

        Assert.Equal(4, sample.Stride);
        Assert.Equal(2_500, sample.Entries.Count);

        string? key = RangeSplitPolicy.ComputeSplitKey(sample.Entries, sample.KeyCount, sample.Stride, threshold: 9_000, minRangeSize: 10, null, out _);

        // The median entry, 1,250, is the key at position 5,000.
        Assert.Equal("k05000", key);
        Assert.Null(RangeSplitPolicy.ComputeSplitKey(sample.Entries, sample.KeyCount, sample.Stride, threshold: 10_001, minRangeSize: 10, null, out _));
    }

    [Fact]
    public void StridedSample_KeepsTheMinimumChildSizeInKeys()
    {
        // A hot tail picks the 75th percentile: entry 1,875, the key at position 7,500. A minimum child of 3,000
        // keys bounds the split at position 7,000 (entry 1,750), so the right child keeps 3,000 keys.
        var entries = new List<(string Key, HLCTimestamp LastModified)>(2_500);
        for (int i = 0; i < 2_500; i++)
            entries.Add(($"k{i * 4:D5}", new HLCTimestamp(0, i, 0)));

        Assert.True(RangeSplitPolicy.IsMonotonicAppend(entries));

        Assert.Equal("k07000", RangeSplitPolicy.ComputeSplitKey(entries, keyCount: 10_000, stride: 4, threshold: 100, minRangeSize: 3_000, null, out _));
        Assert.Equal("k07500", RangeSplitPolicy.ComputeSplitKey(entries, keyCount: 10_000, stride: 4, threshold: 100, minRangeSize: 10, null, out _));

        // The left bound rounds up: a minimum of 3,001 keys needs entry 751 (position 3,004), and the right bound
        // rounds down: entry 1,749 (position 6,996) leaves 3,004 keys on the right.
        Assert.True(RangeSplitPolicy.TryGetSplitIndexBounds(2_500, 10_000, 4, 3_001, out int lowest, out int highest));
        Assert.Equal(751, lowest);
        Assert.Equal(1_749, highest);

        // No index leaves 5,001 keys on both sides of 10,000.
        Assert.False(RangeSplitPolicy.TryGetSplitIndexBounds(2_500, 10_000, 4, 5_001, out _, out _));
    }

    [Fact]
    public void NoMinimumChildSize_WithAWarmHistogram_StaysInsideTheSample()
    {
        // With a minimum of 0 the centroid sweep once read one entry past the end of the sample.
        var sample = MakeSample(4);
        var freq = new Dictionary<string, long> { ["k0000"] = 10, ["k0001"] = 10, ["k0002"] = 10, ["k0003"] = 10 };

        Assert.Equal("k0002", RangeSplitPolicy.ComputeSplitKey(sample, threshold: 1, minRangeSize: 0, freq, out double imbalance));
        Assert.Equal(0.5, imbalance);

        Assert.Equal("k0002", RangeSplitPolicy.ComputeSplitKey(sample, threshold: 1, minRangeSize: -5, freq, out _));
    }
}
