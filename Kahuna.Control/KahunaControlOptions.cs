using CommandLine;

namespace Kahuna.Control;

/// <summary>
/// Represents the available options for configuring and executing commands
/// via the command-line interface for the Kahuna system. This class
/// provides a variety of optional parameters to customize the behavior
/// of the kahuna-cli tool.
/// </summary>
public sealed class KahunaControlOptions
{
    [Option('c', "connection-source", Required = false, HelpText = "Set the connection string, a comma-separated list of endpoints. Defaults to http://127.0.0.1:8083")]
    public string? ConnectionSource { get; set; }

    [Option('t', "default-timeout", Required = false, HelpText = "Sets the default client-side timeout in seconds")]
    public int DefaultTimeout { get; set; } = 10;

    [Option("format", Required = false, HelpText = "Defines the output format (console, json)")]
    public string? Format { get; set; }

    [Option("set", Required = false, HelpText = "Executes a 'set' command")]
    public string? Set { get; set; }

    [Option("get", Required = false, HelpText = "Executes a 'get' command")]
    public string? Get { get; set; }

    [Option("extend", Required = false, HelpText = "Executes a 'extend' command")]
    public string? Extend { get; set; }

    [Option("value", Required = false, HelpText = "Establish the parameter 'value'")]
    public string? Value { get; set; }

    [Option("get-by-prefix", Required = false, HelpText = "Executes a 'get-by-prefix' command")]
    public string? GetByBucket { get; set; }

    [Option("scan-by-prefix", Required = false, HelpText = "Executes a 'scan-by-prefix' command")]
    public string? ScanByPrefix { get; set; }

    [Option("watch", Required = false, HelpText = "Watches every key that starts with the given prefix until Ctrl+C")]
    public string? Watch { get; set; }

    [Option("watch-keys-only", Required = false, HelpText = "Makes 'watch' print keys without their values")]
    public bool WatchKeysOnly { get; set; }

    [Option("watch-from", Required = false, HelpText = "Makes 'watch' replay every retained event above this timestamp first (node:physical:counter or physical ms)")]
    public string? WatchFrom { get; set; }

    [Option("history-hold-acquire", Required = false, HelpText = "Holds the history of --partitions from --history-from for the given holder")]
    public string? HistoryHoldAcquire { get; set; }

    [Option("history-hold-renew", Required = false, HelpText = "Renews the given history holds (comma-separated ids), moving them to --history-from when given")]
    public string? HistoryHoldRenew { get; set; }

    [Option("history-hold-release", Required = false, HelpText = "Releases the given history holds (comma-separated ids)")]
    public string? HistoryHoldRelease { get; set; }

    [Option("history-hold-list", Required = false, HelpText = "Lists the history holds, of --holder when given")]
    public bool HistoryHoldList { get; set; }

    [Option("partitions", Required = false, HelpText = "Comma-separated data partitions for --history-hold-acquire")]
    public string? Partitions { get; set; }

    [Option("history-from", Required = false, HelpText = "Timestamp for a history hold (node:physical:counter or physical ms)")]
    public string? HistoryFrom { get; set; }

    [Option("lease-ms", Required = false, HelpText = "Lease of a history hold in milliseconds. Default 600000")]
    public int LeaseMs { get; set; } = 600_000;

    [Option("holder", Required = false, HelpText = "Limits --history-hold-list to one holder")]
    public string? Holder { get; set; }

    [Option("expires", Required = false, HelpText = "Defines the 'expires' parameter")]
    public int Expires { get; set; }

    [Option("lock", Required = false, HelpText = "Acquires a lock by the given name")]
    public string? Lock { get; set; }

    [Option("unlock", Required = false, HelpText = "Unlocks a lock by the given name")]
    public string? Unlock { get; set; }

    [Option("extend-lock", Required = false, HelpText = "Extends the lock by the given name")]
    public string? ExtendLock { get; set; }

    [Option("owner", Required = false, HelpText = "References the current owner of a lock")]
    public string? Owner { get; set; }

    [Option("create-sequence", Required = false, HelpText = "Creates a persistent sequence by the given name")]
    public string? CreateSequence { get; set; }

    [Option("get-sequence", Required = false, HelpText = "Gets sequence information by the given name")]
    public string? GetSequence { get; set; }

    [Option("next-sequence", Required = false, HelpText = "Reserves the next value for the sequence by the given name")]
    public string? NextSequence { get; set; }

    [Option("reserve-sequence", Required = false, HelpText = "Reserves a range of values for the sequence by the given name")]
    public string? ReserveSequence { get; set; }

    [Option("delete-sequence", Required = false, HelpText = "Deletes a persistent sequence by the given name")]
    public string? DeleteSequence { get; set; }

    [Option("update-sequence", Required = false, HelpText = "Rewrites a sequence's parameters and starts a new incarnation of its value stream. Takes about one server block lease to answer")]
    public string? UpdateSequence { get; set; }

    [Option("current-value", Required = false, HelpText = "Sets the sequence's reserved high-water mark when updating; the next value issued is this plus the increment")]
    public long? CurrentValue { get; set; }

    [Option("block-size", Required = false, HelpText = "Values the sequence reserves per commit. 1 is gap-free at one commit, with its fsync, per value")]
    public int? BlockSize { get; set; }

    [Option("remove-max-value", Required = false, HelpText = "Removes the sequence's maximum when updating")]
    public bool RemoveMaxValue { get; set; }

    [Option("remove-block-size", Required = false, HelpText = "Returns the sequence to the server-wide block size when updating")]
    public bool RemoveBlockSize { get; set; }

    [Option("initial-value", Required = false, HelpText = "Defines the initial value for a sequence")]
    public long InitialValue { get; set; }

    // Nullable rather than defaulted, because an update must be able to tell "the caller typed an
    // increment" from "the caller typed nothing". A defaulted 1 would make every update silently rewrite
    // the increment. Create supplies the default at its own call site.
    [Option("increment", Required = false, HelpText = "Defines the increment for a sequence")]
    public long? Increment { get; set; }

    [Option("max-value", Required = false, HelpText = "Defines the optional maximum value for a sequence")]
    public long? MaxValue { get; set; }

    [Option("count", Required = false, HelpText = "Defines the number of sequence values to reserve")]
    public int Count { get; set; } = 1;

    [Option("idempotency-key", Required = false, HelpText = "Defines an optional idempotency key for sequence allocation")]
    public string? IdempotencyKey { get; set; }

    [Option("insecure", Required = false, HelpText = "Skip TLS certificate validation (useful for self-signed certs in dev/standalone mode)")]
    public bool Insecure { get; set; }

    [Option("admin-key-file", Required = false, HelpText = "Path to a file that holds the admin key (the first line that is not blank and does not start with #). Sent only with admin commands: cluster leave, replication factor, range register/split/merge, backups and restore. Required against a node started with --admin-api-key-file")]
    public string? AdminKeyFile { get; set; }

    [Option("cluster-members", Required = false, HelpText = "Prints the live cluster membership roster")]
    public bool ClusterMembers { get; set; }

    [Option("cluster-leave", Required = false, HelpText = "Asks a node to leave the cluster roster (decommission). Target it with --node when the connection lists several endpoints; stop the process afterwards")]
    public bool ClusterLeave { get; set; }

    [Option("node", Required = false, HelpText = "Endpoint of the node a cluster command targets, e.g. https://localhost:8082")]
    public string? Node { get; set; }

    [Option("cluster-placement", Required = false, HelpText = "Prints the per-partition replica placement table (replicas, roles, effective replication factor, locally hosted partitions)")]
    public bool ClusterPlacement { get; set; }

    [Option("cluster-routing", Required = false, HelpText = "Prints the routing metadata a node publishes to clients: the leader endpoint of each data partition and the ranges of each key space. Narrow the key spaces with --key-space, or ask one node with --node")]
    public bool ClusterRouting { get; set; }

    [Option("set-replication-factor", Required = false, HelpText = "Commits a per-partition replication-factor override; requires --partition. 0 clears the override. Tries each connected endpoint until the meta-partition leader accepts (or target one with --node)")]
    public int? SetReplicationFactor { get; set; }

    [Option("partition", Required = false, HelpText = "Data partition id a placement command targets")]
    public int? Partition { get; set; }

    [Option("ranges", Required = false, HelpText = "Prints the key-range map the answering node has applied: the ranges per key space, the partition serving each, and that node's routing mode. Narrow it with --key-space")]
    public bool Ranges { get; set; }

    [Option("key-space", Required = false, HelpText = "Key space a range command targets, e.g. jepsen/register (a key's prefix up to its last '/')")]
    public string? KeySpace { get; set; }

    [Option("register-key-range", Required = false, HelpText = "Puts a key space under key-range routing and seeds its whole-space descriptor. Sent to EVERY connected endpoint, because the routing-mode half is node-local; use --node to target one and accept a half-configured cluster")]
    public string? RegisterKeyRange { get; set; }

    [Option("unregister-key-range", Required = false, HelpText = "Removes a key space's range descriptors. Sent to every connected endpoint, like --register-key-range")]
    public string? UnregisterKeyRange { get; set; }

    [Option("split-range", Required = false, HelpText = "Splits the range covering --split-key in the given key space, at exactly that key. Leader-only: tries each connected endpoint until one accepts (or target one with --node)")]
    public string? SplitRange { get; set; }

    [Option("split-key", Required = false, HelpText = "Where --split-range cuts. The covering range [S,E) becomes [S,key) and [key,E), so the key itself lands in the upper half")]
    public string? SplitKey { get; set; }

    [Option("merge-ranges", Required = false, HelpText = "Runs the merge pass, folding adjacent ranges that have fallen below the configured minimum. Scans every key space — the pass has no per-space variant — and is leader-only")]
    public bool MergeRanges { get; set; }

    [Option("backup-full", Required = false, HelpText = "Takes a full backup on the connected node")]
    public bool BackupFull { get; set; }

    [Option("backup-incremental", Required = false, HelpText = "Takes an incremental backup; requires --parent-backup-id")]
    public bool BackupIncremental { get; set; }

    [Option("backup-coordinated", Required = false, HelpText = "Takes a coordinated full backup using the cluster-wide safe snapshot timestamp")]
    public bool BackupCoordinated { get; set; }

    [Option("list-backups", Required = false, HelpText = "Lists all backups in the node's catalog")]
    public bool ListBackups { get; set; }

    [Option("backup-chain", Required = false, HelpText = "Resolves and validates the backup chain for the given leaf backup ID")]
    public Guid? BackupChain { get; set; }

    [Option("backup-gc", Required = false, HelpText = "Reclaims backup disk on the node: sweeps orphaned/leftover artifacts and enforces retention. Add --backup-gc-dry-run to preview without deleting")]
    public bool BackupGc { get; set; }

    [Option("backup-gc-dry-run", Required = false, HelpText = "With --backup-gc, report what would be reclaimed without deleting anything")]
    public bool BackupGcDryRun { get; set; }

    [Option("parent-backup-id", Required = false, HelpText = "Parent backup ID for incremental backups")]
    public Guid? ParentBackupId { get; set; }

    [Option("restore", Required = false, HelpText = "Restores the backup chain ending at the given leaf backup ID to --target-dir")]
    public Guid? Restore { get; set; }

    [Option("target-dir", Required = false, HelpText = "Target directory for restore output")]
    public string? TargetDir { get; set; }

    [Option("target-time-ms", Required = false, HelpText = "Point-in-time to restore to (ms since Unix epoch; 0 = chain max)")]
    public long TargetTimeMs { get; set; }
}
