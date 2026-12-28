using Kommander.Data;

namespace Kahuna.Server.Tests;

/// <summary>
/// Keeps entries of a node's partition logs aside and applies them in their order on release. For each
/// partition the node keeps every entry from the first one that the partition's condition accepts. The node
/// acknowledges a kept entry, so its replication goes on: it is a node whose apply of that log is behind.
/// </summary>
internal sealed class HeldPartitionLogs
{
    private sealed class Held(Func<RaftLog, bool> firstHeld)
    {
        public readonly Func<RaftLog, bool> FirstHeld = firstHeld;

        public readonly Queue<RaftLog> Entries = new();

        public bool Holding;
    }

    private readonly KahunaManager node;

    private readonly object gate = new();

    private readonly Dictionary<int, Held> partitions = [];

    private RaftLog? replaying;

    public HeldPartitionLogs(KahunaManager node)
    {
        this.node = node;

        node.KeyValues.ReplicationDispatcher.ApplySkipForTesting = (partitionId, log) =>
        {
            lock (gate)
            {
                if (ReferenceEquals(log, replaying) || !partitions.TryGetValue(partitionId, out Held? held))
                    return false;

                if (!held.Holding && !held.FirstHeld(log))
                    return false;

                held.Holding = true;
                held.Entries.Enqueue(log);
                return true;
            }
        };
    }

    public void Hold(int partition, Func<RaftLog, bool> firstHeld)
    {
        lock (gate)
            partitions[partition] = new Held(firstHeld);
    }

    public int Count(int partition)
    {
        lock (gate)
            return partitions.TryGetValue(partition, out Held? held) ? held.Entries.Count : 0;
    }

    /// <summary>Stops keeping the entries of one partition and drops the kept ones without applying them, as a
    /// snapshot install that covers them replaces them.</summary>
    public void Discard(int partition)
    {
        lock (gate)
            partitions.Remove(partition);
    }

    /// <summary>Applies the kept entries of one partition in their order. An entry that arrives during the
    /// release is kept behind them, so the order of the log holds.</summary>
    public async Task ReleaseAsync(int partition)
    {
        while (true)
        {
            RaftLog log;

            lock (gate)
            {
                if (!partitions.TryGetValue(partition, out Held? held) || !held.Entries.TryDequeue(out log!))
                {
                    partitions.Remove(partition);
                    replaying = null;
                    return;
                }

                replaying = log;
            }

            Assert.True(await node.KeyValues.ReplicationDispatcher.OnReplicationReceived(partition, log));
        }
    }
}
