using Kahuna.Server.Persistence;
using Kahuna.Server.Persistence.Backend;

namespace Kahuna.Server.Tests.Simulation;

/// <summary>
/// The disk of one simulated node: it outlives the node, and it loses on a crash what it did not make durable.
///
/// <para><b>Durability model.</b> A synced write returns only when it is durable, as a synced write to a real
/// disk does. It waits <see cref="WriteLatencyMilliseconds"/> of simulated time in the disk queue, then it is
/// applied to the written state, which the open backend reads, and it is durable together with every earlier
/// write. A write that is not synced is applied to the written state at once and becomes durable together with
/// the next synced write, or at <see cref="Sync"/>, because a store syncs its log in write order. Row writes are
/// synced when <see cref="SyncWrites"/> is true, as the RocksDB backend writes them. Floor writes are always
/// synced. Revision prunes are not kept at all: the memory backend that holds the written state prunes nothing,
/// so there is nothing to keep.</para>
///
/// <para><b>Disk queue.</b> One write at a time goes through the disk, so writes apply in the order they entered
/// the queue. A synced write blocks its caller's thread for its latency, as a slow fsync does.</para>
///
/// <para><b>Crash.</b> <see cref="Crash"/> drops every write that is not durable, fails every write that waits in
/// the disk queue, and closes the open backend, so a write that the dead node still makes fails.
/// <see cref="Open"/> then builds a new backend from the durable writes, in their order.</para>
///
/// <para>The storage writes no files. Checkpoints are not supported.</para>
/// </summary>
internal sealed class SimulatedStorage : IDisposable
{
    private readonly Lock gate = new();

    private readonly Func<TimeSpan, CancellationToken, Task> delay;

    /// <summary>Lets one write at a time through the disk.</summary>
    private readonly SemaphoreSlim diskQueue = new(1, 1);

    /// <summary>The writes that are durable, in write order. Guarded by <see cref="gate"/>.</summary>
    private readonly List<StorageWrite> durable = [];

    /// <summary>The writes that are not synced yet, in write order. Guarded by <see cref="gate"/>.</summary>
    private readonly List<StorageWrite> pending = [];

    private SimulatedPersistenceBackend? open;

    /// <summary>Cancelled when the open backend closes, so the writes that wait in the disk queue fail.</summary>
    private CancellationTokenSource openLifetime = new();

    private int failNextWrites;

    private bool failWrites;

    private bool outOfSpace;

    private long writes;

    private long failedWrites;

    private long writesLostOnCrash;

    private long crashes;

    /// <param name="name">The name of the node that owns the storage, for messages.</param>
    /// <param name="delay">Waits for a span of simulated time.</param>
    public SimulatedStorage(string name, Func<TimeSpan, CancellationToken, Task> delay)
    {
        Name = name;
        this.delay = delay;
    }

    public string Name { get; }

    /// <summary>The simulated time that a synced write waits in the disk queue. Zero returns at once.</summary>
    public long WriteLatencyMilliseconds { get; set; }

    /// <summary>
    /// Whether the row writes (key values, locks and deletes) are synced. False keeps them in the written state
    /// until the next synced write or <see cref="Sync"/>, so a crash before then loses them.
    /// </summary>
    public bool SyncWrites { get; set; } = true;

    /// <summary>The backend of the running node, or null after a crash and before the next <see cref="Open"/>.</summary>
    public SimulatedPersistenceBackend? Backend
    {
        get
        {
            lock (gate)
                return open;
        }
    }

    public long Writes => Interlocked.Read(ref writes);

    public long FailedWrites => Interlocked.Read(ref failedWrites);

    public long WritesLostOnCrash => Interlocked.Read(ref writesLostOnCrash);

    public long Crashes => Interlocked.Read(ref crashes);

    /// <summary>The number of writes that are not durable yet.</summary>
    public int PendingWrites
    {
        get
        {
            lock (gate)
                return pending.Count;
        }
    }

    /// <summary>
    /// Builds the backend of a node that starts on this storage, from the durable writes.
    /// </summary>
    /// <exception cref="InvalidOperationException">A backend is already open.</exception>
    public SimulatedPersistenceBackend Open()
    {
        lock (gate)
        {
            if (open is not null)
                throw new InvalidOperationException($"The storage of {Name} is already open.");

            MemoryPersistenceBackend written = new();

            foreach (StorageWrite write in durable)
                write.ApplyTo(written);

            openLifetime.Dispose();
            openLifetime = new CancellationTokenSource();
            open = new SimulatedPersistenceBackend(this, written);
            return open;
        }
    }

    /// <summary>
    /// Drops every write that is not durable and closes the open backend. The next <see cref="Open"/> sees only
    /// the durable writes.
    /// </summary>
    public void Crash()
    {
        lock (gate)
        {
            Interlocked.Add(ref writesLostOnCrash, pending.Count);
            Interlocked.Increment(ref crashes);
            pending.Clear();

            CloseOpen();
        }
    }

    /// <summary>Closes the open backend after a clean stop. Every write the node made becomes durable.</summary>
    public void Close()
    {
        lock (gate)
        {
            Sync();
            CloseOpen();
        }
    }

    /// <summary>Closes the open backend at the end of a run. The writes keep their state.</summary>
    public void Dispose()
    {
        lock (gate)
        {
            CloseOpen();
            openLifetime.Dispose();
        }

        diskQueue.Dispose();
    }

    /// <summary>Makes every write that is not synced durable now.</summary>
    public void Sync()
    {
        lock (gate)
        {
            durable.AddRange(pending);
            pending.Clear();
        }
    }

    /// <summary>Closes the open backend and fails the writes that wait in the disk queue. Called under <see cref="gate"/>.</summary>
    private void CloseOpen()
    {
        openLifetime.Cancel();
        open?.Close();
        open = null;
    }

    /// <summary>Fails the next <paramref name="count"/> writes. A failed write changes nothing.</summary>
    public void FailNextWrites(int count) => Interlocked.Exchange(ref failNextWrites, count);

    /// <summary>Fails every write while set. A failed write changes nothing.</summary>
    public void SetFailWrites(bool value) => Volatile.Write(ref failWrites, value);

    /// <summary>
    /// Fails every write while set, as a full disk does, and refuses the recovery that a node tries after a
    /// storage failure.
    /// </summary>
    public void SetOutOfSpace(bool value) => Volatile.Write(ref outOfSpace, value);

    /// <summary>Removes every fault.</summary>
    public void ClearFaults()
    {
        Interlocked.Exchange(ref failNextWrites, 0);
        Volatile.Write(ref failWrites, false);
        Volatile.Write(ref outOfSpace, false);
    }

    public bool IsOutOfSpace => Volatile.Read(ref outOfSpace);

    /// <summary>
    /// Applies one write for <paramref name="backend"/>: checks the faults, applies it to the written state, and
    /// records it for the durable state. Answers false for a failed write and for a write of a closed backend.
    /// </summary>
    internal bool Apply(SimulatedPersistenceBackend backend, StorageWrite write, bool synced)
    {
        CancellationToken lifetime;

        lock (gate)
        {
            if (!ReferenceEquals(open, backend))
                return false;

            lifetime = openLifetime.Token;
        }

        try
        {
            // The backend contract is synchronous, so the write blocks its caller as a disk write does.
            diskQueue.Wait(lifetime);
        }
        catch (OperationCanceledException)
        {
            return false;
        }

        try
        {
            long latency = WriteLatencyMilliseconds;

            if (synced && latency > 0)
            {
                try
                {
                    delay(TimeSpan.FromMilliseconds(latency), lifetime).GetAwaiter().GetResult();
                }
                catch (OperationCanceledException)
                {
                    return false;
                }
            }

            return ApplyNow(backend, write, synced);
        }
        finally
        {
            diskQueue.Release();
        }
    }

    private bool ApplyNow(SimulatedPersistenceBackend backend, StorageWrite write, bool synced)
    {
        lock (gate)
        {
            if (!ReferenceEquals(open, backend))
                return false;

            if (Volatile.Read(ref outOfSpace) || Volatile.Read(ref failWrites) || TakeFailure())
            {
                Interlocked.Increment(ref failedWrites);
                return false;
            }

            if (!write.ApplyTo(backend.Written))
            {
                Interlocked.Increment(ref failedWrites);
                return false;
            }

            Interlocked.Increment(ref writes);

            if (synced)
            {
                // A sync also makes durable every earlier write.
                durable.AddRange(pending);
                pending.Clear();
                durable.Add(write);
                return true;
            }

            pending.Add(write);
            return true;
        }
    }

    private bool TakeFailure()
    {
        while (true)
        {
            int remaining = Volatile.Read(ref failNextWrites);
            if (remaining <= 0)
                return false;

            if (Interlocked.CompareExchange(ref failNextWrites, remaining - 1, remaining) == remaining)
                return true;
        }
    }

}

/// <summary>One write to a simulated storage, kept so that a restart can apply it again.</summary>
internal abstract class StorageWrite
{
    /// <summary>Applies the write to <paramref name="backend"/> and answers the backend's result.</summary>
    public abstract bool ApplyTo(IPersistenceBackend backend);

    public sealed class KeyValues(List<PersistenceRequestItem> items) : StorageWrite
    {
        public override bool ApplyTo(IPersistenceBackend backend) => backend.StoreKeyValues(new List<PersistenceRequestItem>(items));
    }

    public sealed class Locks(List<PersistenceRequestItem> items) : StorageWrite
    {
        public override bool ApplyTo(IPersistenceBackend backend) => backend.StoreLocks(new List<PersistenceRequestItem>(items));
    }

    public sealed class Floors((int PartitionId, long Floor)[] floors) : StorageWrite
    {
        public override bool ApplyTo(IPersistenceBackend backend) => backend.StoreDurabilityFloors(floors);
    }

    public sealed class RemoveFloor(int partitionId) : StorageWrite
    {
        public override bool ApplyTo(IPersistenceBackend backend) => backend.RemoveDurabilityFloor(partitionId);
    }

    public sealed class RemoveAllFloors : StorageWrite
    {
        public override bool ApplyTo(IPersistenceBackend backend) => backend.RemoveAllDurabilityFloors();
    }

    public sealed class DeleteKeyValues(string[] keys) : StorageWrite
    {
        public override bool ApplyTo(IPersistenceBackend backend) => backend.DeleteKeyValues(keys);
    }

    public sealed class DeleteLocks(string[] resources) : StorageWrite
    {
        public override bool ApplyTo(IPersistenceBackend backend) => backend.DeleteLocks(resources);
    }
}
