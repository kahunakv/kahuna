using Kommander.Data;
using Kommander.Time;

using Kahuna.Server.Replication;
using Kahuna.Server.Replication.Protos;

namespace Kahuna.Server.KeyValues.Ranges;

/// <summary>
/// The range seals of each data partition this node hosts, in the order of the partition's log.
///
/// <para>The range map says which partition owns a key, and it is replicated on the meta partition only. A replica of a
/// data partition can be current on its own log and behind on the meta partition. If it becomes the leader after a split
/// or a merge moved a range away, its map still gives it the range. A seal puts the same fact into the log of the
/// partition itself: a replica cannot lead the partition before it applied every entry of that log, so each later
/// leader knows that the interval moved (see <see cref="RangeSealGate"/> for how it uses the seal).</para>
///
/// <para><b>State.</b> One array of seals for each partition, replaced as a whole and read with no lock. A partition
/// with no seal costs one dictionary lookup, and a node with no seal costs one field read.</para>
///
/// <para><b>Apply.</b> Every change comes from the log of the partition or from a whole-partition snapshot. An entry can
/// be delivered twice, and a replay can start below the state that a snapshot installed, so the two operations are
/// idempotent: a seal is added once for each move and interval, and a lift removes it when it is there. A new seal
/// removes each seal it supersedes. That is safe also when the new move fails and its seal is lifted: the partition
/// owned the whole interval when the move started, so there is nothing left that the older seal protects.</para>
///
/// <para><b>Durability.</b> The log of the partition is compacted, so the state is also in one file. A change is in the
/// file before the apply reports success. An apply whose write failed keeps the change in memory and reports failure,
/// and the log then keeps the entry for the next restart.</para>
///
/// <para><b>A file that cannot be read</b> loses seals of entries that are no longer in the log. <see cref="Unreadable"/>
/// is then true until the node confirmed its range map with the meta partition: such a map contains each move whose
/// seal was lost. A file that is written before the confirmation carries the same fact, so a restart does not lose
/// it.</para>
/// </summary>
internal sealed class RangeSealStore
{
    private static readonly RangeSeal[] None = [];

    // Replaced whole under stateLock and read lock-free.
    private volatile Dictionary<int, RangeSeal[]> partitions = [];

    private readonly object stateLock = new();

    private readonly string? path;

    private readonly ILogger<IKahuna> logger;

    private volatile bool unreadable;

    public RangeSealStore(string? storagePath, string? storageRevision, ILogger<IKahuna> logger)
    {
        this.logger = logger;
        path = string.IsNullOrEmpty(storagePath) ? null : Path.Combine(storagePath, $"rangeseals_{storageRevision}.snapshot");
        Load();
    }

    /// <summary>Whether the durable copy could not be read, in this process or before a restart, so seals can be missing.
    /// See <see cref="MarkMapConfirmed"/>.</summary>
    public bool Unreadable => unreadable;

    /// <summary>The seals of <paramref name="partitionId"/>, oldest first. The caller must not change the array.</summary>
    public RangeSeal[] Of(int partitionId)
    {
        Dictionary<int, RangeSeal[]> current = partitions;
        return current.Count != 0 && current.TryGetValue(partitionId, out RangeSeal[]? seals) ? seals : None;
    }

    /// <summary>The partitions that have a seal now.</summary>
    public IReadOnlyCollection<int> SealedPartitions => partitions.Keys;

    /// <summary>
    /// Applies a committed entry of <paramref name="partitionId"/>, live or in a replay. False when the entry cannot be
    /// read or the durable copy could not be written: the entry is then not certified as durable, and the log keeps it.
    /// </summary>
    public bool Apply(int partitionId, RaftLog log)
    {
        if (log.LogType != ReplicationTypes.RangeSeal || log.LogData is not { Length: > 0 } data)
            return true;

        try
        {
            RangeSealDeltaMessage delta = ReplicationSerializer.UnserializeRangeSealDeltaMessage(data);

            lock (stateLock)
            {
                RangeSeal[] before = Of(partitionId);
                List<RangeSeal> after = [.. before];

                foreach (RangeSealMessage message in delta.Lifted)
                {
                    RangeSeal lifted = FromMessage(message);
                    after.RemoveAll(seal => seal.IsSameMove(lifted));
                }

                foreach (RangeSealMessage message in delta.Sealed)
                    Add(after, FromMessage(message));

                ReplaceLocked(partitionId, after);
                PersistLocked();
            }

            return true;
        }
        catch (Exception ex)
        {
            logger.LogError(ex, "Failed to apply range-seal entry {LogIndex} of partition {PartitionId}", log.Id, partitionId);
            return false;
        }
    }

    /// <summary>
    /// Replaces the seals of <paramref name="partitionId"/> with those of a whole-partition snapshot. Durable when it
    /// returns; throws when it cannot be persisted, so the install fails and is driven again.
    /// </summary>
    public void Install(int partitionId, RangeSealPartitionMessage snapshot)
    {
        lock (stateLock)
        {
            ReplaceLocked(partitionId, [.. snapshot.Seals.Select(FromMessage)]);
            PersistLocked();
        }
    }

    /// <summary>The seals of <paramref name="partitionId"/> for a whole-partition snapshot; an empty message when it has
    /// none.</summary>
    public RangeSealPartitionMessage Export(int partitionId) => ToMessage(partitionId, Of(partitionId));

    /// <summary>
    /// Removes the seals of a partition this node no longer hosts. The node can host the partition again only through
    /// its log or a snapshot, and both bring the seals back.
    /// </summary>
    public void Forget(int partitionId)
    {
        lock (stateLock)
        {
            if (Of(partitionId).Length == 0)
                return;

            ReplaceLocked(partitionId, []);

            try
            {
                PersistLocked();
            }
            catch (Exception ex) when (ex is IOException or UnauthorizedAccessException)
            {
                // A seal that comes back after a restart belongs to a partition the node does not host.
                logger.LogWarning(ex, "Could not remove the range seals of partition {PartitionId} from {Path}", partitionId, path);
            }
        }
    }

    /// <summary>
    /// The range map of this node holds every move that was committed before a moment in this process lifetime, so a
    /// seal that an unreadable file lost is no longer needed here. Writes the file again.
    /// </summary>
    public void MarkMapConfirmed()
    {
        lock (stateLock)
        {
            if (!unreadable)
                return;

            unreadable = false;

            try
            {
                PersistLocked();
            }
            catch (Exception ex) when (ex is IOException or UnauthorizedAccessException)
            {
                logger.LogError(ex, "Could not write the range-seal file {Path} again", path);
            }
        }
    }

    internal static RangeSealMessage ToMessage(in RangeSeal seal)
    {
        RangeSealMessage message = new()
        {
            KeySpace = seal.KeySpace,
            Generation = seal.Generation,
            OwnerNode = seal.Owner.N,
            OwnerPhysical = seal.Owner.L,
            OwnerCounter = seal.Owner.C
        };

        if (seal.StartKey is not null)
            message.StartKey = seal.StartKey;

        if (seal.EndKey is not null)
            message.EndKey = seal.EndKey;

        return message;
    }

    private static RangeSeal FromMessage(RangeSealMessage message) => new(
        message.KeySpace,
        message.HasStartKey ? message.StartKey : null,
        message.HasEndKey ? message.EndKey : null,
        message.Generation,
        new HLCTimestamp(message.OwnerNode, message.OwnerPhysical, message.OwnerCounter));

    private static RangeSealPartitionMessage ToMessage(int partitionId, RangeSeal[] seals)
    {
        RangeSealPartitionMessage message = new() { PartitionId = partitionId };

        foreach (RangeSeal seal in seals)
            message.Seals.Add(ToMessage(seal));

        return message;
    }

    private static void Add(List<RangeSeal> seals, RangeSeal added)
    {
        // The seal of the same move, from an entry that is delivered again, is one of those it supersedes.
        seals.RemoveAll(seal => added.Supersedes(seal));
        seals.Add(added);
    }

    private void ReplaceLocked(int partitionId, List<RangeSeal> seals)
    {
        Dictionary<int, RangeSeal[]> next = new(partitions);

        if (seals.Count == 0)
            next.Remove(partitionId);
        else
            next[partitionId] = [.. seals];

        partitions = next;
    }

    private void PersistLocked()
    {
        if (path is null)
            return;

        RangeSealStateMessage state = new() { Incomplete = unreadable };

        foreach ((int partitionId, RangeSeal[] seals) in partitions)
            state.Partitions.Add(ToMessage(partitionId, seals));

        string temp = path + ".tmp";

        // On the disk before the rename: the log can drop the entry once this returns.
        using (FileStream stream = new(temp, FileMode.Create, FileAccess.Write, FileShare.None))
        {
            stream.Write(ReplicationSerializer.Serialize(state));
            stream.Flush(flushToDisk: true);
        }

        File.Move(temp, path, overwrite: true);
    }

    private void Load()
    {
        if (path is null || !File.Exists(path))
            return;

        try
        {
            Dictionary<int, RangeSeal[]> loaded = [];
            RangeSealStateMessage state = ReplicationSerializer.UnserializeRangeSealStateMessage(File.ReadAllBytes(path));

            foreach (RangeSealPartitionMessage partition in state.Partitions)
            {
                if (partition.Seals.Count > 0)
                    loaded[partition.PartitionId] = [.. partition.Seals.Select(FromMessage)];
            }

            partitions = loaded;

            if (state.Incomplete)
            {
                unreadable = true;
                logger.LogWarning("The range-seal file {Path} was written after an earlier copy could not be read; this node serves no key until it confirmed its range map with the meta partition", path);
            }
        }
        catch (Exception ex) when (ex is Google.Protobuf.InvalidProtocolBufferException or IOException or UnauthorizedAccessException)
        {
            unreadable = true;
            logger.LogError(ex, "The range-seal file {Path} cannot be read; this node serves no key until it confirmed its range map with the meta partition", path);
        }
    }
}
