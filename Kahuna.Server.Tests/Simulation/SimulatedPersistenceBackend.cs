using Kahuna.Server.KeyValues;
using Kahuna.Server.Locks.Data;
using Kahuna.Server.Persistence;
using Kahuna.Server.Persistence.Backend;
using Kahuna.Server.Persistence.Pitr;
using Kommander.Time;

namespace Kahuna.Server.Tests.Simulation;

/// <summary>
/// The persistence backend of a simulated node. Reads come from the written state of its
/// <see cref="SimulatedStorage"/>, and every write goes through the storage, which decides when the write is
/// durable and which faults apply. After a crash the backend is closed: its writes fail and its reads see the
/// state at the crash.
/// <para>
/// The backend keeps durability floors, as the disk backends do, so the node's durability provider reads an
/// absent floor of a data partition as an empty store.
/// </para>
/// </summary>
internal sealed class SimulatedPersistenceBackend : IPersistenceBackend, IDisposable
{
    private readonly SimulatedStorage storage;

    private readonly IPersistenceBackend written;

    private volatile bool closed;

    internal SimulatedPersistenceBackend(SimulatedStorage storage, MemoryPersistenceBackend written)
    {
        this.storage = storage;
        this.written = written;
    }

    /// <summary>The written state. Only the storage changes it.</summary>
    internal IPersistenceBackend Written => written;

    /// <summary>True after a crash or a clean stop of the storage.</summary>
    public bool IsClosed => closed;

    internal void Close() => closed = true;

    private bool Write(StorageWrite write, bool synced) => !closed && storage.Apply(this, write, synced);

    public bool StoreLocks(List<PersistenceRequestItem> items) =>
        Write(new StorageWrite.Locks(new List<PersistenceRequestItem>(items)), storage.SyncWrites);

    public bool StoreKeyValues(List<PersistenceRequestItem> items) =>
        Write(new StorageWrite.KeyValues(new List<PersistenceRequestItem>(items)), storage.SyncWrites);

    public bool StoreDurabilityFloors(IReadOnlyList<(int PartitionId, long Floor)> floors) =>
        Write(new StorageWrite.Floors([.. floors]), synced: true);

    public long GetDurabilityFloor(int partitionId) => written.GetDurabilityFloor(partitionId);

    public bool RemoveDurabilityFloor(int partitionId) => Write(new StorageWrite.RemoveFloor(partitionId), synced: true);

    public bool RemoveAllDurabilityFloors() => Write(new StorageWrite.RemoveAllFloors(), synced: true);

    public bool TryRecoverFromStorageFailure() => !closed && !storage.IsOutOfSpace;

    public string? GetFailStopReason() => null;

    public bool KeepsDurabilityFloors => true;

    public bool ServesReadsFromMemory => written.ServesReadsFromMemory;

    public LockRow? GetLock(string resource) => written.GetLock(resource);

    /// <summary>
    /// The point reads of a key that the node made: its current row, a batch of rows, or its row with recent
    /// revisions. A key that a node holds in memory is read from here only when it loads the key.
    /// </summary>
    public long KeyLoads => Interlocked.Read(ref keyLoads);

    private long keyLoads;

    public ReadOnlyKeyValueEntry? GetKeyValue(string keyName)
    {
        Interlocked.Increment(ref keyLoads);
        return written.GetKeyValue(keyName);
    }

    public ReadOnlyKeyValueEntry?[] GetKeyValues(string[] keyNames)
    {
        Interlocked.Add(ref keyLoads, keyNames.Length);
        return written.GetKeyValues(keyNames);
    }

    public ReadOnlyKeyValueEntry? GetKeyValueRevision(string keyName, long revision) =>
        written.GetKeyValueRevision(keyName, revision);

    public ReadOnlyKeyValueEntry? GetKeyValueRevisionAtOrBefore(string keyName, long maxRevision, HLCTimestamp readTimestamp) =>
        written.GetKeyValueRevisionAtOrBefore(keyName, maxRevision, readTimestamp);

    public ReadOnlyKeyValueEntry? GetKeyValueRevisionAtOrBefore(string keyName, long maxRevision, HLCTimestamp readTimestamp, ref KeyValueScanTally tally) =>
        written.GetKeyValueRevisionAtOrBefore(keyName, maxRevision, readTimestamp, ref tally);

    public KeyValueHydration GetKeyValueWithRecentRevisions(string keyName, int recentRevisions)
    {
        Interlocked.Increment(ref keyLoads);
        return written.GetKeyValueWithRecentRevisions(keyName, recentRevisions);
    }

    public List<(string, ReadOnlyKeyValueEntry)> GetKeyValueByPrefix(string prefixKeyName) =>
        written.GetKeyValueByPrefix(prefixKeyName);

    public List<(string Key, ReadOnlyKeyValueEntry Current, ReadOnlyKeyValueEntry? Snapshot)> GetKeyValueByPrefixAtOrBefore(
        string prefixKeyName, HLCTimestamp readTimestamp, Func<bool>? shouldAbort = null) =>
        written.GetKeyValueByPrefixAtOrBefore(prefixKeyName, readTimestamp, shouldAbort);

    public List<(string, ReadOnlyKeyValueEntry)> GetKeyValueByRange(string prefix, string? startKey, int limit) =>
        written.GetKeyValueByRange(prefix, startKey, limit);

    public List<(string, ReadOnlyKeyValueEntry)> GetKeyValueByRange(string prefix, string? startKey, int limit, ref KeyValueScanTally tally) =>
        written.GetKeyValueByRange(prefix, startKey, limit, ref tally);

    public List<(string, ReadOnlyKeyValueEntry)> GetKeyValueByRange(
        string prefix, string? startKey, string? endKey, bool endInclusive, int limit, ref KeyValueScanTally tally) =>
        written.GetKeyValueByRange(prefix, startKey, endKey, endInclusive, limit, ref tally);

    public bool StepsOverDeadRuns => written.StepsOverDeadRuns;

    public List<(string, ReadOnlyKeyValueEntry)> GetKeyValueByRange(
        string prefix, string? startKey, string? endKey, bool endInclusive, int limit, SteppedDeadRuns? steppedOver, ref KeyValueScanTally tally) =>
        written.GetKeyValueByRange(prefix, startKey, endKey, endInclusive, limit, steppedOver, ref tally);

    public KeyValueScanPage ScanKeyValues(string? cursor, int limit) => written.ScanKeyValues(cursor, limit);

    public LockScanPage ScanLocks(string? cursor, int limit) => written.ScanLocks(cursor, limit);

    public bool DeleteKeyValues(IReadOnlyList<string> keys) =>
        Write(new StorageWrite.DeleteKeyValues([.. keys]), storage.SyncWrites);

    public bool DeleteLocks(IReadOnlyList<string> resources) =>
        Write(new StorageWrite.DeleteLocks([.. resources]), storage.SyncWrites);

    public bool PruneKeyValueRevisions(
        IReadOnlyCollection<string>? keys,
        int retentionCount,
        TimeSpan retentionAge,
        int batchSize,
        HLCTimestamp floorTimestamp,
        out RevisionPruneResult result) =>
        written.PruneKeyValueRevisions(keys, retentionCount, retentionAge, batchSize, floorTimestamp, out result);

    public CheckpointResult CreateCheckpoint(string destinationPath, long appliedIndex, HLCTimestamp appliedTime) =>
        throw new NotSupportedException("The simulated backend writes no files, so it takes no checkpoint.");

    public CheckpointResult CreateCheckpointAsOf(string destinationPath, long appliedIndex, HLCTimestamp cut, CancellationToken ct = default) =>
        throw new NotSupportedException("The simulated backend writes no files, so it takes no checkpoint.");

    public HLCTimestamp GetPrunedHistoryFloor() => written.GetPrunedHistoryFloor();

    /// <summary>Does nothing: the storage, not the node, owns the state.</summary>
    public void Dispose()
    {
    }
}
