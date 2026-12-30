using Kahuna.Shared.KeyValue;

namespace Kahuna.Server.KeyValues.Transactions;

/// <summary>
/// The exception that ends a pessimistic script when it does not get one of the locks it needs. A script takes its
/// locks before its first statement, so at that point it read nothing and wrote nothing.
/// </summary>
internal static class ScriptLockRefusal
{
    /// <summary>A key lock that was not granted.</summary>
    public static KahunaServerException ForKey(string key, KeyValueDurability durability, KeyValueResponseType answer) =>
        Create("Failed to acquire lock: " + key + " " + durability, answer);

    /// <summary>A prefix lock that was not granted.</summary>
    public static KahunaServerException ForPrefix(string prefix, KeyValueDurability durability, KeyValueResponseType answer) =>
        Create("Failed to acquire prefix lock: " + prefix + " " + durability, answer);

    /// <summary>
    /// Another transaction that holds the lock, a write that still replicates and a leader change all end without the
    /// caller, and a new run takes new locks, so the script is retryable. Every other answer, such as an empty key or
    /// a prefix whose key space is split into ranges, is the same on each run, so the script stays aborted.
    /// </summary>
    private static KahunaServerException Create(string reason, KeyValueResponseType answer) =>
        answer is KeyValueResponseType.AlreadyLocked or KeyValueResponseType.WaitingForReplication or KeyValueResponseType.MustRetry
            ? new KahunaRetryableException(reason)
            : new KahunaAbortedException(reason);
}
