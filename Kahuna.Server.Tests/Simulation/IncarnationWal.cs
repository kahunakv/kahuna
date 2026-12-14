using Kommander.Data;
using Kommander.Time;
using Kommander.WAL;

namespace Kahuna.Server.Tests.Simulation;

/// <summary>
/// The write-ahead log that one incarnation of a simulated node writes through. It forwards to the node's
/// <see cref="Kommander.Simulation.WAL.SimulatedWAL"/>, which outlives the incarnation, until
/// <see cref="Fence"/>. After the fence every change fails and the log is not touched.
/// <para>
/// A crash fences the incarnation before the log loses its unsynced writes. The threads of the dead node keep
/// running until its disposal ends, and without the fence a late write of the dead node would land in the log
/// that the next incarnation opens.
/// </para>
/// <para>
/// Each change checks the fence and runs on the log under one lock, and <see cref="Fence"/> takes the same lock. A
/// change that started before the fence ends before the fence returns, so the crash image that the harness takes
/// next holds it or not as the log decides, and no change of the dead incarnation reaches the log after that.
/// </para>
/// <para>
/// A sync write of a slow log waits for simulated time inside the lock, and the changes after it wait for the lock,
/// as they wait in the disk queue of the log. A crash cuts the power of the log before it calls <see cref="Fence"/>.
/// The power cut fails the waiting write, so the fence does not wait for a step that only the crashing caller can run.
/// </para>
/// </summary>
internal sealed class IncarnationWal(IWAL inner) : IWAL
{
    private readonly Lock admission = new();

    private bool fenced;

    public bool IsFenced
    {
        get
        {
            lock (admission)
                return fenced;
        }
    }

    /// <summary>
    /// Stops every change from this incarnation. Waits for a change that already started. Reads still pass.
    /// </summary>
    public void Fence()
    {
        lock (admission)
            fenced = true;
    }

    /// <summary>
    /// Runs inside the lock of each change that passed the fence check, before the change reaches the log. A test
    /// uses it to hold a change that already started while another thread fences the incarnation.
    /// </summary>
    internal Action? BeforeChange { get; set; }

    /// <summary>Runs <paramref name="change"/> unless the incarnation is fenced, and answers <paramref name="refused"/> then.</summary>
    private T Admit<T>(Func<T> change, T refused)
    {
        lock (admission)
        {
            if (fenced)
                return refused;

            BeforeChange?.Invoke();
            return change();
        }
    }

    public List<RaftLog> ReadLogs(int partitionId) => inner.ReadLogs(partitionId);

    public List<RaftLog> ReadLogsRange(int partitionId, long startLogIndex, int maxEntries = int.MaxValue) =>
        inner.ReadLogsRange(partitionId, startLogIndex, maxEntries);

    public List<RaftLog> ReadLogsRange(int partitionId, long startLogIndex, int maxEntries, long maxBytes) =>
        inner.ReadLogsRange(partitionId, startLogIndex, maxEntries, maxBytes);

    public long GetTermAt(int partitionId, long logIndex) => inner.GetTermAt(partitionId, logIndex);

    public (long Term, HLCTimestamp Time) GetTermAndTimeAt(int partitionId, long logIndex) => inner.GetTermAndTimeAt(partitionId, logIndex);

    public bool SerializesSyncedWrites => inner.SerializesSyncedWrites;

    public RaftOperationStatus Write(List<(int, List<RaftLog>)> logs) =>
        Admit(() => inner.Write(logs), RaftOperationStatus.Errored);

    public RaftOperationStatus Write(List<(int, List<RaftLog>)> logs, bool sync) =>
        Admit(() => inner.Write(logs, sync), RaftOperationStatus.Errored);

    public RaftOperationStatus Write(List<(int, List<RaftLog>)> logs, bool sync, IReadOnlyDictionary<int, long>? acknowledgedPresence) =>
        Admit(() => inner.Write(logs, sync, acknowledgedPresence), RaftOperationStatus.Errored);

    public long GetAcknowledgedPresence(int partitionId) => inner.GetAcknowledgedPresence(partitionId);

    public bool SetAcknowledgedPresence(int partitionId, long value) => Admit(() => inner.SetAcknowledgedPresence(partitionId, value), false);

    public string? GetFailStopReason() => inner.GetFailStopReason();

    public string? GetLostSyncedWritesReason(int partitionId) => inner.GetLostSyncedWritesReason(partitionId);

    public bool MarkLostSyncedWritesReconciled(int partitionId) => Admit(() => inner.MarkLostSyncedWritesReconciled(partitionId), false);

    public long GetMaxLog(int partitionId) => inner.GetMaxLog(partitionId);

    public long GetCurrentTerm(int partitionId) => inner.GetCurrentTerm(partitionId);

    public long GetLastCheckpoint(int partitionId) => inner.GetLastCheckpoint(partitionId);

    public long GetCompactionFloor(int partitionId) => inner.GetCompactionFloor(partitionId);

    public int CountPersistedLogs(int partitionId) => inner.CountPersistedLogs(partitionId);

    public int CountRemovableLogs(int partitionId) => inner.CountRemovableLogs(partitionId);

    public string? GetMetaData(string key) => inner.GetMetaData(key);

    public bool SetMetaData(string key, string value) => Admit(() => inner.SetMetaData(key, value), false);

    public bool PersistHardState(int partitionId, long currentTerm, string? votedFor) =>
        Admit(() => inner.PersistHardState(partitionId, currentTerm, votedFor), false);

    public bool TryGetHardState(int partitionId, out long currentTerm, out string? votedFor) =>
        inner.TryGetHardState(partitionId, out currentTerm, out votedFor);

    public bool PersistHlcFloor(int partitionId, long floorL) => Admit(() => inner.PersistHlcFloor(partitionId, floorL), false);

    public long GetHlcFloor(int partitionId) => inner.GetHlcFloor(partitionId);

    public (RaftOperationStatus Status, int Removed) CompactLogsOlderThan(
        int partitionId, long lastCheckpoint, int compactNumberEntries, int? maxTotalEntries = null) =>
        Admit(() => inner.CompactLogsOlderThan(partitionId, lastCheckpoint, compactNumberEntries, maxTotalEntries), (RaftOperationStatus.Errored, 0));

    public RaftOperationStatus DeletePartitionWAL(int partitionId) =>
        Admit(() => inner.DeletePartitionWAL(partitionId), RaftOperationStatus.Errored);

    public RaftOperationStatus TruncateLogsAfter(int partitionId, long afterLogId) =>
        Admit(() => inner.TruncateLogsAfter(partitionId, afterLogId), RaftOperationStatus.Errored);

    public (RaftOperationStatus Status, long MaxLogId) TruncateLogsAfterAndGetMax(int partitionId, long afterLogId)
    {
        lock (admission)
        {
            if (fenced)
                return (RaftOperationStatus.Errored, inner.GetMaxLog(partitionId));

            BeforeChange?.Invoke();
            return inner.TruncateLogsAfterAndGetMax(partitionId, afterLogId);
        }
    }

    public RaftOperationStatus TruncateProposedLogsAfter(int partitionId, long afterLogId) =>
        Admit(() => inner.TruncateProposedLogsAfter(partitionId, afterLogId), RaftOperationStatus.Errored);

    public (RaftOperationStatus Status, bool SuffixTruncated) InstallSnapshotBoundary(
        int partitionId, long snapshotIndex, long lastIncludedTerm, bool sync) =>
        Admit(() => inner.InstallSnapshotBoundary(partitionId, snapshotIndex, lastIncludedTerm, sync), (RaftOperationStatus.Errored, false));

    /// <summary>Does nothing: the simulated log outlives the incarnation.</summary>
    public void Dispose()
    {
    }
}
