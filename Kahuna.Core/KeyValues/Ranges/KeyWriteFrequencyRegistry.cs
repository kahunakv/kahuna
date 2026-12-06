
/**
 * This file is part of Kahuna
 *
 * For the full copyright and license information, please view the LICENSE.txt
 * file that was distributed with this source code.
 */

using System.Collections.Concurrent;

namespace Kahuna.Server.KeyValues.Ranges;

/// <summary>
/// Node-wide registry that maps Raft partition IDs to their
/// <see cref="KeyWriteFrequencyTracker"/> instances.
///
/// <para>
/// One tracker per partition is created on first write and lives until a merge retires the
/// partition. A partition holds ranges of many key spaces, so its tracker counts the writes of all
/// of them. The registry is a shared singleton: the replicator records writes into it; the split
/// trigger reads snapshots from it to locate the write centroid.
/// </para>
/// </summary>
internal sealed class KeyWriteFrequencyRegistry
{
    private readonly ConcurrentDictionary<int, KeyWriteFrequencyTracker> _trackers = new();

    /// <summary>
    /// Returns the tracker for <paramref name="partitionId"/>, creating it on first access.
    /// </summary>
    public KeyWriteFrequencyTracker GetOrCreate(int partitionId) =>
        _trackers.GetOrAdd(partitionId, static _ => new KeyWriteFrequencyTracker());

    /// <summary>
    /// Returns the tracker for <paramref name="partitionId"/>, or <c>null</c> if no writes
    /// have been recorded for that partition yet.
    /// </summary>
    public KeyWriteFrequencyTracker? TryGet(int partitionId) =>
        _trackers.TryGetValue(partitionId, out KeyWriteFrequencyTracker? t) ? t : null;

    /// <summary>
    /// Removes the tracker for <paramref name="partitionId"/>.
    /// Called when a merge retires the partition, so its tracker memory is released.
    /// </summary>
    public void Remove(int partitionId) => _trackers.TryRemove(partitionId, out _);

    /// <summary>
    /// Returns all (partitionId, tracker) pairs currently registered.
    /// Used by the periodic split checker to decay all trackers in one pass.
    /// </summary>
    public IEnumerable<KeyValuePair<int, KeyWriteFrequencyTracker>> All => _trackers;
}
