
using Kommander.Time;

namespace Kahuna.Server.KeyValues.Ranges;

/// <summary>
/// Pure policy: given an ordered sample of <c>(key, LastModified)</c> entries for a range,
/// computes the split key.
///
/// <para>
/// <b>Normal distribution:</b> returns the median key (ordinal position <c>count/2</c>).
/// </para>
///
/// <para>
/// <b>Monotonic-append detection ("gen_id() / hot tail" pattern):</b> if the most-recently
/// written quarter of the sample are clustered in the last quarter of the ordinal key space
/// (i.e. 75 %+ of the recently-written keys sit above the 75th-percentile key), the range is
/// monotonically-appended at its tail. In that case, splitting at the median would put all future
/// writes on the right half and leave the left half cold. Instead, the policy splits at the
/// 75th-percentile key, which (a) moves the hot tail to the new partition and (b) keeps a
/// reasonably-sized cold left half.
/// </para>
///
/// <para>
/// <b>Write-centroid split:</b> when a <c>writeFrequency</c> map is supplied and
/// non-empty, the policy finds the split index that most evenly bisects the cumulative write
/// count across the sample (the write centroid). If the centroid cannot put each child below
/// <see cref="IndivisibleImbalance"/> the function still returns the best-effort split key but
/// <paramref name="achievableImbalance"/> is set to the worst-case fraction so callers can apply
/// the indivisibility guard.
/// </para>
/// </summary>
internal static class RangeSplitPolicy
{
    /// <summary>
    /// Imbalance fraction at or above which a range is considered indivisible by load.
    /// A value of 1.0 means all writes are on one key.
    /// </summary>
    internal const double IndivisibleImbalance = 1.0;

    /// <summary>
    /// Computes the split key for the given ordered key sample using only key count
    /// (count-based, unchanged from earlier behaviour).
    /// </summary>
    /// <param name="sample">
    /// Keys in ordinal order, each paired with their <c>LastModified</c> timestamp.
    /// Must be non-empty and already sorted ascending by key.
    /// </param>
    /// <param name="threshold">
    /// The minimum number of keys a range must contain before a split is triggered.
    /// If <c>sample.Count &lt; threshold</c> the method returns <c>null</c>.
    /// </param>
    /// <param name="minRangeSize">
    /// Minimum keys each half must have after the split.
    /// Ensures neither child range is trivially small.
    /// </param>
    /// <returns>The split key, or <c>null</c> if the range should not be split.</returns>
    public static string? ComputeSplitKey(
        IReadOnlyList<(string Key, HLCTimestamp LastModified)> sample,
        int threshold,
        int minRangeSize)
    {
        return ComputeSplitKey(sample, threshold, minRangeSize, null, out _);
    }

    /// <summary>
    /// Computes the split key for the given ordered key sample, optionally using a
    /// write-frequency histogram to locate the write centroid.
    /// </summary>
    /// <param name="sample">
    /// Keys in ordinal order, each paired with their <c>LastModified</c> timestamp.
    /// Must be non-empty and already sorted ascending by key.
    /// </param>
    /// <param name="threshold">
    /// The minimum number of keys a range must contain before a split is triggered.
    /// If <c>sample.Count &lt; threshold</c> the method returns <c>null</c>.
    /// </param>
    /// <param name="minRangeSize">
    /// Minimum keys each half must have after the split.
    /// Ensures neither child range is trivially small.
    /// </param>
    /// <param name="writeFrequency">
    /// Optional per-key write-count map snapshot. When non-null and non-empty the policy
    /// picks the key that best bisects cumulative writes. When null or empty the policy falls
    /// back to the count-based median/percentile path.
    /// </param>
    /// <param name="achievableImbalance">
    /// Output: the best achievable write-imbalance fraction in <c>[0.5, 1.0]</c>.
    /// <c>max(leftWrites, rightWrites) / totalWrites</c> at the chosen split index.
    /// <c>0</c> when <paramref name="writeFrequency"/> is null or empty (count path).
    /// Callers use this to enforce the indivisibility guard.
    /// </param>
    /// <returns>The split key, or <c>null</c> if the range should not be split.</returns>
    public static string? ComputeSplitKey(
        IReadOnlyList<(string Key, HLCTimestamp LastModified)> sample,
        int threshold,
        int minRangeSize,
        IReadOnlyDictionary<string, long>? writeFrequency,
        out double achievableImbalance) =>
        ComputeSplitKey(sample, sample.Count, stride: 1, threshold, minRangeSize, writeFrequency, out achievableImbalance);

    /// <summary>
    /// Computes the split key from an evenly spaced sample of <paramref name="keyCount"/> keys of a range. With a
    /// stride of 1 the sample holds every key, and the result is the same as the overload without a stride.
    /// </summary>
    /// <param name="sample">
    /// Keys in ordinal order, each paired with their <c>LastModified</c> timestamp. Entry <c>i</c> is the key at
    /// position <c>i * stride</c> among the <paramref name="keyCount"/> keys (see <see cref="RangeKeySample"/>).
    /// </param>
    /// <param name="keyCount">The number of keys the sample stands for.</param>
    /// <param name="stride">The number of keys each sample entry stands for; at least 1.</param>
    /// <param name="threshold">
    /// The minimum number of keys a range must contain before a split is triggered, compared with
    /// <paramref name="keyCount"/>.
    /// </param>
    /// <param name="minRangeSize">Minimum keys each child must have after the split, in keys, not in sample entries.</param>
    /// <param name="writeFrequency">See the overload without a stride. Only the writes of sampled keys count; the
    /// overload that takes a <see cref="RangeKeySample"/> counts the writes of every key.</param>
    /// <param name="achievableImbalance">See the overload without a stride.</param>
    /// <returns>The split key, or <c>null</c> if the range should not be split.</returns>
    public static string? ComputeSplitKey(
        IReadOnlyList<(string Key, HLCTimestamp LastModified)> sample,
        long keyCount,
        int stride,
        int threshold,
        int minRangeSize,
        IReadOnlyDictionary<string, long>? writeFrequency,
        out double achievableImbalance) =>
        ComputeSplitKeyCore(sample, keyCount, stride, threshold, minRangeSize, writeFrequency, entryWrites: null, out achievableImbalance);

    /// <summary>
    /// Computes the split key from a <see cref="RangeKeySample"/> of a whole range. The write centroid uses the
    /// sample's <see cref="RangeKeySample.EntryWrites"/>, so the writes of a key between two sample entries count on
    /// the entry before it. A split at entry <c>i</c> leaves the keys of entries <c>0</c> to <c>i - 1</c> in the left
    /// child, so the centroid is exact to one stride. At a stride of 1, with the write count of each key added, the
    /// result is the same as the overload that takes a write-frequency map.
    /// </summary>
    /// <param name="sample">The sample of the range, in key order.</param>
    /// <param name="threshold">The minimum number of keys a range must contain before a split is triggered, compared
    /// with <see cref="RangeKeySample.KeyCount"/>.</param>
    /// <param name="minRangeSize">Minimum keys each child must have after the split.</param>
    /// <param name="achievableImbalance">See the overload without a stride. <c>0</c> when the sample carries fewer
    /// writes than entries (the count path).</param>
    /// <returns>The split key, or <c>null</c> if the range should not be split.</returns>
    public static string? ComputeSplitKey(
        RangeKeySample sample,
        int threshold,
        int minRangeSize,
        out double achievableImbalance) =>
        ComputeSplitKeyCore(
            sample.Entries, sample.KeyCount, sample.Stride, threshold, minRangeSize, writeFrequency: null, sample.EntryWrites, out achievableImbalance);

    /// <summary>
    /// The split-key rule. The write centroid reads <paramref name="entryWrites"/> when it is given, and otherwise
    /// the write count of each sampled key in <paramref name="writeFrequency"/>.
    /// </summary>
    private static string? ComputeSplitKeyCore(
        IReadOnlyList<(string Key, HLCTimestamp LastModified)> sample,
        long keyCount,
        int stride,
        int threshold,
        int minRangeSize,
        IReadOnlyDictionary<string, long>? writeFrequency,
        IReadOnlyList<long>? entryWrites,
        out double achievableImbalance)
    {
        achievableImbalance = 0;

        if (keyCount < threshold || sample.Count == 0)
            return null;

        // Guard: if the sample can't produce two children each with minRangeSize keys, refuse to
        // split. This can happen when threshold < 2*minRangeSize (misconfiguration) or when the
        // range is too small. Math.Clamp(x, lo, hi) throws when lo > hi, so the bounds are checked
        // before it is reached.
        if (!TryGetSplitIndexBounds(sample.Count, keyCount, stride, minRangeSize, out int lowest, out int highest))
            return null;

        // ── Write-centroid path ────────────────────────────────────────────────
        // Use when the write-frequency histogram is warm and at least some of the sample keys carry
        // writes, so the centroid is meaningful. Falls back to the count-based path when the
        // histogram is cold (post-failover blind window).
        IReadOnlyList<long>? weights = entryWrites ?? WeightsOfSampledKeys(sample, writeFrequency);

        if (weights is not null)
        {
            string? centroidKey = TryComputeWriteCentroid(
                sample, lowest, highest, weights, out achievableImbalance);

            if (centroidKey is not null)
                return centroidKey;

            // Histogram present but the write signal is too weak to trust (no sample keys
            // matched, or fewer total writes than sample entries — decay residue / warm-up on a
            // different key set). Fall through to the count-based path.
            achievableImbalance = 0;
        }

        // ── Count-based path ───────────────────────────────────────────────────
        int splitIndex = IsMonotonicAppend(sample)
            ? ComputePercentileIndex(sample.Count, 75)
            : ComputePercentileIndex(sample.Count, 50);

        // Clamp so both children have at least minRangeSize keys.
        splitIndex = Math.Clamp(splitIndex, lowest, highest);

        // After clamping, re-check feasibility.
        if (splitIndex <= 0 || splitIndex >= sample.Count)
            return null;

        return sample[splitIndex].Key;
    }

    /// <summary>
    /// The write count of each sampled key, or <c>null</c> when <paramref name="writeFrequency"/> is null or empty.
    /// </summary>
    private static long[]? WeightsOfSampledKeys(
        IReadOnlyList<(string Key, HLCTimestamp LastModified)> sample,
        IReadOnlyDictionary<string, long>? writeFrequency)
    {
        if (writeFrequency is not { Count: > 0 })
            return null;

        long[] weights = new long[sample.Count];

        for (int i = 0; i < sample.Count; i++)
            weights[i] = writeFrequency.TryGetValue(sample[i].Key, out long freq) ? freq : 0;

        return weights;
    }

    /// <summary>
    /// The lowest and the highest sample index a split can use so that each child keeps at least
    /// <paramref name="minRangeSize"/> keys. A split at sample index <c>i</c> leaves <c>i * stride</c> keys in the
    /// left child and <c>keyCount - i * stride</c> in the right child. Returns false when no index meets both
    /// bounds. A negative minimum counts as 0. The highest index is also the last sample entry, so a minimum of 0
    /// cannot name an entry past the end.
    /// </summary>
    internal static bool TryGetSplitIndexBounds(
        int sampleCount, long keyCount, int stride, int minRangeSize, out int lowest, out int highest)
    {
        long minimum = Math.Max(minRangeSize, 0);
        long step = Math.Max(stride, 1);

        long lowestIndex  = (minimum + step - 1) / step;
        long highestIndex = Math.Min((keyCount - minimum) / step, sampleCount - 1L);

        if (keyCount < minimum || lowestIndex > highestIndex)
        {
            lowest = highest = 0;
            return false;
        }

        lowest  = (int)lowestIndex;
        highest = (int)highestIndex;
        return true;
    }

    /// <summary>
    /// Detects the hot-key shape on a range that is too small for <see cref="ComputeSplitKey"/>
    /// to divide. Such a range produces no split key, and without this probe it would also
    /// produce no signal: the size guard returns before the indivisibility guard, so a hot
    /// range that shrank below <c>2 * minRangeSize</c> keys stays invisible in the metrics
    /// while the load checker keeps declining to act on it.
    ///
    /// <para>
    /// Returns <c>true</c> when the histogram is warm and the busiest sampled key carries at
    /// least <paramref name="imbalanceMax"/> of the writes recorded against the sample — the
    /// same condition the centroid-based guard refuses, reached without a candidate boundary
    /// because none exists. The warmth bar is the one <c>TryComputeWriteCentroid</c> trusts:
    /// fewer total writes than sampled keys is decay residue or warm-up noise, not load.
    /// </para>
    /// </summary>
    /// <param name="sample">All keys of the range, in ordinal order. A range small enough for
    /// this probe fits entirely in one sample, so the counts are exact, not estimates.</param>
    /// <param name="writeFrequency">Per-key write-count snapshot for the range's partition,
    /// or <c>null</c> when no tracker exists. Entries outside the sample are ignored: after a
    /// split, a tracker can briefly carry residue from beyond the range's bounds.</param>
    /// <param name="imbalanceMax">The configured write-imbalance ceiling; <c>0</c> disables
    /// the probe, mirroring the centroid guard.</param>
    /// <param name="topShare">The busiest key's fraction of the sampled writes, for logging.
    /// <c>0</c> when the probe does not apply.</param>
    public static bool HasIndivisibleWriteConcentration(
        IReadOnlyList<(string Key, HLCTimestamp LastModified)> sample,
        IReadOnlyDictionary<string, long>? writeFrequency,
        double imbalanceMax,
        out double topShare)
    {
        topShare = 0;

        if (imbalanceMax <= 0 || sample.Count == 0 || writeFrequency is not { Count: > 0 })
            return false;

        long totalWrites = 0;
        long maxWrites = 0;

        for (int i = 0; i < sample.Count; i++)
        {
            if (!writeFrequency.TryGetValue(sample[i].Key, out long writes))
                continue;

            totalWrites += writes;

            if (writes > maxWrites)
                maxWrites = writes;
        }

        if (totalWrites < sample.Count)
            return false;

        topShare = (double)maxWrites / totalWrites;
        return topShare >= imbalanceMax;
    }

    // ── write-centroid helpers ────────────────────────────────────────────────

    /// <summary>
    /// Finds the split index that best bisects cumulative writes across the ordered sample.
    /// <paramref name="weights"/> holds one write total per sample entry.
    /// Returns null when the histogram carries less than one recorded write per sample entry
    /// (<c>totalWrites &lt; sample.Count</c>): such a histogram is decay residue or a partial
    /// warm-up — a handful of keys that survived <see cref="KeyWriteFrequencyTracker.Decay"/>
    /// while the rest were forgotten — not a load signal. Bisecting that residue produces
    /// wildly unbalanced splits (e.g. 7 leftover entries at the bottom of a uniformly-written
    /// range pull the split key into the first few keys). A genuinely hot range accumulates
    /// far more writes than sample entries, so real load always clears this bar.
    /// </summary>
    private static string? TryComputeWriteCentroid(
        IReadOnlyList<(string Key, HLCTimestamp LastModified)> sample,
        int lowest,
        int highest,
        IReadOnlyList<long> weights,
        out double achievableImbalance)
    {
        achievableImbalance = 0;

        long totalWrites = 0;

        for (int i = 0; i < weights.Count; i++)
            totalWrites += weights[i];

        // Weak write signal — histogram is cold, or holds only decay residue / a partial
        // warm-up covering a sliver of the range. Averaging less than one write per sample
        // entry means the counts are noise, and bisecting noise concentrates the split at
        // whichever end of the key space the residue happens to sit. Fall back to the
        // count-based path.
        if (totalWrites < sample.Count)
            return null;

        // Prefix-sum sweep: find the split index i (left = [0..i), right = [i..n)) in
        // [lowest, highest] that minimises |leftSum − rightSum|, i.e. puts the split at the write
        // centroid. Pre-seed leftSum with the first lowest elements so the invariant holds:
        // at the start of iteration i, leftSum = sum(weights[0..i-1]).
        long leftSum = 0;
        for (int j = 0; j < lowest; j++)
            leftSum += weights[j];

        long bestDiff = long.MaxValue;
        int bestIdx = -1;

        for (int i = lowest; i <= highest; i++)
        {
            // At this point leftSum = sum(weights[0..i-1]) — the left half for split at i.
            long rightSum = totalWrites - leftSum;
            long diff = Math.Abs(leftSum - rightSum);

            if (diff < bestDiff)
            {
                bestDiff = diff;
                bestIdx = i;
            }

            // Advance leftSum for the next iteration: include weights[i] in the left half.
            leftSum += weights[i];
        }

        if (bestIdx <= 0 || bestIdx >= sample.Count)
            return null;

        // Compute and report the achievable imbalance fraction for the chosen split.
        long bestLeft = 0;
        for (int i = 0; i < bestIdx; i++)
            bestLeft += weights[i];
        long bestRight = totalWrites - bestLeft;
        achievableImbalance = (double)Math.Max(bestLeft, bestRight) / totalWrites;

        return sample[bestIdx].Key;
    }

    /// <summary>
    /// Returns <c>true</c> when inserts are top-skewed (monotonic-append pattern).
    ///
    /// <para>
    /// Heuristic: consider the 25 % most-recently-modified keys. If 75 %+ of them
    /// sit in the top-25 % ordinal tail of the sample, the range has a hot tail.
    /// </para>
    /// </summary>
    internal static bool IsMonotonicAppend(IReadOnlyList<(string Key, HLCTimestamp LastModified)> sample)
    {
        if (sample.Count < 4)
            return false;

        // Find the timestamp cutoff: top 25 % most-recently-modified.
        // Sort a copy by LastModified descending to get the cutoff without mutating the input.
        int recentCount = Math.Max(1, sample.Count / 4);
        HLCTimestamp cutoff = GetNthLargestTimestamp(sample, recentCount);

        // Count how many recently-modified keys fall in the top-25 % ordinal tail.
        int tailStart = ComputePercentileIndex(sample.Count, 75);
        int recentInTail = 0;
        int totalRecent  = 0;

        for (int i = 0; i < sample.Count; i++)
        {
            if (sample[i].LastModified.CompareTo(cutoff) >= 0)
            {
                totalRecent++;
                if (i >= tailStart)
                    recentInTail++;
            }
        }

        if (totalRecent == 0)
            return false;

        // Hot-tail threshold: 75 % of recent writes are in the top quartile.
        return recentInTail * 4 >= totalRecent * 3;
    }

    // ── helpers ──────────────────────────────────────────────────────────────

    private static int ComputePercentileIndex(int count, int percentile) =>
        (int)Math.Round(count * percentile / 100.0);

    /// <summary>
    /// Returns the timestamp of the <paramref name="n"/>-th largest entry (1-based).
    /// Uses a full O(n log n) sort on a copied timestamp list; the list is bounded by
    /// <see cref="RangeSplitTrigger.MaxSampleKeys"/> so this is acceptable.
    /// </summary>
    private static HLCTimestamp GetNthLargestTimestamp(
        IReadOnlyList<(string Key, HLCTimestamp LastModified)> sample,
        int n)
    {
        List<HLCTimestamp> ts = new(sample.Count);
        foreach ((_, HLCTimestamp lm) in sample)
            ts.Add(lm);

        ts.Sort((a, b) => b.CompareTo(a));
        return ts[n - 1];
    }
}
