using Google.Protobuf;

namespace Kahuna.Server.KeyValues;

/// <summary>
/// The per-partition snapshot files that one walk of a store writes: one temporary file for each partition of
/// the capture, moved over the partition's snapshot file when the walk is complete.
///
/// <para>A store holds the entries of every partition in one map, so a capture of one partition reads all of
/// them and keeps its own. A capture of several partitions with this type reads the map once and gives each
/// entry to the file of its partition.</para>
///
/// <para>The files fail one by one. A file that cannot be opened, written or moved is reported and left out
/// (<see cref="Publish"/> answers false for it), and the previous snapshot of that partition stays in place. The
/// other partitions of the capture are not affected.</para>
///
/// <para>Not thread-safe: the owner holds its file lock for the life of the instance.</para>
/// </summary>
internal sealed class PartitionSnapshotFiles : IDisposable
{
    private sealed class Target(int partitionId, string path)
    {
        public readonly int PartitionId = partitionId;

        public readonly string Path = path;

        public string TemporaryPath => Path + ".tmp";

        public FileStream? File;

        // Null once the file failed or was published.
        public CodedOutputStream? Output;
    }

    private readonly Target[] targets;

    private readonly Action<string, Exception> onFailure;

    /// <param name="onFailure">Receives the snapshot path and the exception of each file that fails.</param>
    public PartitionSnapshotFiles(string directory, string prefix, IReadOnlyList<int> partitionIds, Action<string, Exception> onFailure)
    {
        this.onFailure = onFailure;

        targets = new Target[partitionIds.Count];

        for (int i = 0; i < targets.Length; i++)
            targets[i] = new Target(partitionIds[i], Path.Combine(directory, $"{prefix}_p{partitionIds[i]}.snapshot"));

        foreach (Target target in targets)
        {
            try
            {
                target.File = new FileStream(target.TemporaryPath, FileMode.Create, FileAccess.Write, FileShare.None, 64 * 1024);
                target.Output = new CodedOutputStream(target.File);
                OpenCount++;
            }
            catch (Exception ex)
            {
                Abandon(target);
                onFailure(target.Path, ex);
            }
        }
    }

    /// <summary>Number of files that can still be written. At zero the walk has nothing left to do.</summary>
    public int OpenCount { get; private set; }

    /// <summary>Whether entries of the partition are written: it is part of the capture and its file has not failed.</summary>
    public bool Accepts(int partitionId) => Find(partitionId)?.Output is not null;

    /// <summary>
    /// Appends one element of a repeated message field to the partition's file. The bytes are those of the
    /// field in a whole serialized message. The entry is serialized before the call returns, so the caller can
    /// fill the same instance again.
    /// </summary>
    public void Write(int partitionId, int fieldNumber, IMessage entry)
    {
        if (Find(partitionId) is not { Output: { } output } target)
            return;

        try
        {
            output.WriteTag(fieldNumber, WireFormat.WireType.LengthDelimited);
            output.WriteMessage(entry);
        }
        catch (Exception ex)
        {
            OpenCount--;
            Abandon(target);
            onFailure(target.Path, ex);
        }
    }

    /// <summary>
    /// Closes the partition's temporary file and moves it over its snapshot. Returns true only when the new
    /// snapshot is in place.
    /// </summary>
    public bool Publish(int partitionId)
    {
        if (Find(partitionId) is not { Output: { } output } target)
            return false;

        OpenCount--;

        try
        {
            // Writes the buffered tail, and closes the file under it.
            output.Dispose();
            target.Output = null;
            target.File = null;

            File.Move(target.TemporaryPath, target.Path, overwrite: true);
            return true;
        }
        catch (Exception ex)
        {
            Abandon(target);
            onFailure(target.Path, ex);
            return false;
        }
    }

    /// <summary>Closes the files that were not published. Their temporary files stay, as after any failed
    /// capture: the next capture of the partition replaces them, and no reader opens them.</summary>
    public void Dispose()
    {
        foreach (Target target in targets)
            Abandon(target);
    }

    // A capture has few partitions, so a scan costs less than a hash lookup for each entry of the walk.
    private Target? Find(int partitionId)
    {
        foreach (Target target in targets)
        {
            if (target.PartitionId == partitionId)
                return target;
        }

        return null;
    }

    // Closes the file without the buffered tail of the output: what it holds is discarded.
    private static void Abandon(Target target)
    {
        target.Output = null;

        FileStream? file = target.File;
        target.File = null;

        if (file is null)
            return;

        try
        {
            file.Dispose();
        }
        catch (Exception)
        {
            // The failure that matters was reported when the file was abandoned, and the close of a file that
            // is not published has no result to report.
        }
    }
}
