using Kahuna.Server.KeyValues;
using Kahuna.Server.Locks.Data;
using Kahuna.Server.Persistence;
using Kahuna.Server.Persistence.Backend;
using Kahuna.Server.Persistence.Pitr;
using Kommander.Time;

namespace Kahuna.Server.Tests;

/// <summary>
/// A storage engine that keeps durability floors and does not override
/// <see cref="IPersistenceBackend.RemoveAllDurabilityFloors"/>, as an engine built against an earlier Kahuna.Core
/// does: the interface default answers for it. With <paramref name="keepsFloors"/> false it stands for an engine
/// that keeps no floors. Every other member forwards to <paramref name="inner"/>.
/// </summary>
internal sealed class FloorKeepingEngineBackend(IPersistenceBackend inner, bool keepsFloors) : IPersistenceBackend, IDisposable
{
    public bool KeepsDurabilityFloors => keepsFloors;

    public bool StoreDurabilityFloors(IReadOnlyList<(int PartitionId, long Floor)> floors) => inner.StoreDurabilityFloors(floors);

    public long GetDurabilityFloor(int partitionId) => inner.GetDurabilityFloor(partitionId);

    public bool RemoveDurabilityFloor(int partitionId) => inner.RemoveDurabilityFloor(partitionId);

    public bool StoreKeyValues(List<PersistenceRequestItem> items) => inner.StoreKeyValues(items);

    public bool StoreLocks(List<PersistenceRequestItem> items) => inner.StoreLocks(items);

    public LockRow? GetLock(string resource) => inner.GetLock(resource);

    public ReadOnlyKeyValueEntry? GetKeyValue(string keyName) => inner.GetKeyValue(keyName);

    public ReadOnlyKeyValueEntry? GetKeyValueRevision(string keyName, long revision) => inner.GetKeyValueRevision(keyName, revision);

    public ReadOnlyKeyValueEntry? GetKeyValueRevisionAtOrBefore(string keyName, long maxRevision, HLCTimestamp readTimestamp) =>
        inner.GetKeyValueRevisionAtOrBefore(keyName, maxRevision, readTimestamp);

    public List<(string, ReadOnlyKeyValueEntry)> GetKeyValueByPrefix(string prefixKeyName) => inner.GetKeyValueByPrefix(prefixKeyName);

    public List<(string, ReadOnlyKeyValueEntry)> GetKeyValueByRange(string prefix, string? startKey, int limit) =>
        inner.GetKeyValueByRange(prefix, startKey, limit);

    public bool PruneKeyValueRevisions(IReadOnlyCollection<string>? keys, int retentionCount, TimeSpan retentionAge,
        int batchSize, HLCTimestamp floorTimestamp, out RevisionPruneResult result) =>
        inner.PruneKeyValueRevisions(keys, retentionCount, retentionAge, batchSize, floorTimestamp, out result);

    public CheckpointResult CreateCheckpoint(string destinationPath, long appliedIndex, HLCTimestamp appliedTime) =>
        inner.CreateCheckpoint(destinationPath, appliedIndex, appliedTime);

    public void Dispose() => (inner as IDisposable)?.Dispose();
}
