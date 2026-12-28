using Kommander.Time;

namespace Kahuna.Server.KeyValues;

/// <summary>
/// The rule that kept a range-scan page from being served. The values travel between nodes, so a value keeps its
/// number, and a reader treats a number it does not know as <see cref="Unknown"/>.
/// </summary>
public enum KeyValueScanBlockRule
{
    /// <summary>The page was refused by a rule this node cannot name (a newer peer refused it).</summary>
    Unknown = 0,

    /// <summary>The replication of a direct write of the key is in progress.</summary>
    ReplicationIntent = 1,

    /// <summary>A foreign write intent on the key was claimed by the commit of its transaction. The commit timestamp
    /// is fixed and the actor does not know it, so it can be at or below the snapshot.</summary>
    ClaimedIntent = 2,

    /// <summary>A foreign write intent on the key is prepared to commit at or below the snapshot.</summary>
    PreparedWriteIntent = 3,

    /// <summary>A durable prepared intent on the key has no decision that this node knows.</summary>
    UndecidedIntent = 4,

    /// <summary>Revisions of the key that the snapshot can need are not flushed to the backend yet.</summary>
    UnflushedHistory = 5,

    /// <summary>A prepared intent reached the key after the page read stepped over the stored head of the key, or that
    /// head changed between the page read and its own lookup.</summary>
    HeadNotRead = 6,

    /// <summary>The scheduler of the backend reads refused the page. No key is involved.</summary>
    ReadRefused = 7
}

/// <summary>
/// Why a range-scan page answered that it has to be retried: the rule, the first key it applied to, and the
/// transaction that holds the key when the rule involves one (Zero otherwise). A reader that gives up on the page
/// names it. It never changes what the reader does.
/// </summary>
public sealed record KeyValueScanBlocker(KeyValueScanBlockRule Rule, string? Key, HLCTimestamp TransactionId)
{
    internal static readonly KeyValueScanBlocker ReadRefused = new(KeyValueScanBlockRule.ReadRefused, null, HLCTimestamp.Zero);

    /// <summary>
    /// The text of <paramref name="blocker"/> for a message. A page without one was refused before a scan handler
    /// evaluated a key (a leader change, a partition that restores), or by a peer on an older build.
    /// </summary>
    internal static string Describe(KeyValueScanBlocker? blocker)
    {
        if (blocker is null)
            return "no key named";

        if (blocker.Key is null)
            return blocker.Rule.ToString();

        return blocker.TransactionId.IsNull()
            ? $"{blocker.Rule} on key '{blocker.Key}'"
            : $"{blocker.Rule} on key '{blocker.Key}' held by transaction {blocker.TransactionId}";
    }
}
