using System.Collections.Concurrent;
using Kahuna.Server.Locks.Data;
using Kahuna.Server.KeyValues;
using Kahuna.Server.Persistence;
using Kahuna.Server.Persistence.Backend;
using Kahuna.Server.Persistence.Pitr;
using Kahuna.Server.Persistence.Providers;
using Kahuna.Shared.KeyValue;
using Kommander.Time;
using Microsoft.Extensions.Logging;

namespace Kahuna.Server.Tests;

/// <summary>A memory engine registered under its own name whose point reads take a fixed delay, like a shard opened
/// on first use or a busy device, and that records the clock when each read returned.</summary>
internal sealed class SlowReadBackendProvider(string storageType, int readDelayMs) : IPersistenceBackendProvider
{
    public SlowReadBackend Backend { get; } = new(new MemoryPersistenceBackend(), readDelayMs);

    public string StorageType => storageType;

    public bool KeepsDataOnDisk => false;

    public IPersistenceBackend Open(PersistenceBackendContext context) => Backend;

    public IPersistenceBackend OpenAt(string directory, string revision, ILogger logger) => Backend;

    public string DataDirectory(string storageRoot, string revision) => storageRoot;

    public bool HasData(string storageRoot, string revision) => false;

    public void MergeCheckpointInto(string targetDirectory, string targetRevision, string sourceDirectory, CancellationToken ct)
    {
    }
}

internal sealed class SlowReadBackend(MemoryPersistenceBackend inner, int readDelayMs) : IPersistenceBackend
{
    private readonly ConcurrentDictionary<string, HLCTimestamp> returnedAt = new();

    /// <summary>Reads the node's clock; set once the node runs. Null records nothing.</summary>
    public Func<HLCTimestamp>? Clock { get; set; }

    /// <summary>The clock reading taken when the last point read of <paramref name="key"/> returned.</summary>
    public HLCTimestamp ReadReturnedAt(string key) => returnedAt.TryGetValue(key, out HLCTimestamp at) ? at : HLCTimestamp.Zero;

    // The read scheduler runs point reads on its own I/O threads, so a blocking delay stands in for a slow device.
    public ReadOnlyKeyValueEntry? GetKeyValue(string keyName)
    {
        Thread.Sleep(readDelayMs);
        ReadOnlyKeyValueEntry? row = inner.GetKeyValue(keyName);
        MarkReturned(keyName);
        return row;
    }

    public ReadOnlyKeyValueEntry?[] GetKeyValues(string[] keyNames)
    {
        Thread.Sleep(readDelayMs);
        ReadOnlyKeyValueEntry?[] rows = ((IPersistenceBackend)inner).GetKeyValues(keyNames);
        foreach (string keyName in keyNames)
            MarkReturned(keyName);
        return rows;
    }

    private void MarkReturned(string keyName)
    {
        if (Clock is not null)
            returnedAt[keyName] = Clock();
    }

    public bool StoreKeyValues(List<PersistenceRequestItem> items) => inner.StoreKeyValues(items);
    public bool StoreLocks(List<PersistenceRequestItem> items) => inner.StoreLocks(items);
    public LockRow? GetLock(string resource) => inner.GetLock(resource);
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
}
