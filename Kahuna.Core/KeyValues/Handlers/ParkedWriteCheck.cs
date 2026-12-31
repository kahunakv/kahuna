using Kahuna.Shared.KeyValue;
using Kommander.Time;

namespace Kahuna.Server.KeyValues.Handlers;

/// <summary>What a parked check waits for.</summary>
internal enum WriteWaitReason
{
    /// <summary>Nothing holds the key against the check, and another check goes first: one that found the key free or runs
    /// now, or, for a lock request, one that arrived before it.</summary>
    Turn,

    /// <summary>The write intent of another transaction is on the key.</summary>
    Intent,

    /// <summary>A direct write of the key is still replicating.</summary>
    Replication,

    /// <summary>A durable prepared intent of another transaction covers the key and is not decided.</summary>
    DurableIntent,

    /// <summary>An older transaction that read the key still runs, and the write gives way to it.</summary>
    OlderReader,

    /// <summary>A prefix lock or a range lock of another transaction covers the key.</summary>
    ScopedLock
}

/// <summary>Why a message reached the actor for the checks parked on one of its keys.</summary>
internal enum WriteWaitSignal
{
    /// <summary>The message is not about a parked check.</summary>
    None,

    /// <summary>The check was taken from its queue and runs now.</summary>
    Run,

    /// <summary>The wait limit of the check passed.</summary>
    Limit,

    /// <summary>Something that no key change reports may have ended: look at the queue of the key again.</summary>
    Look
}

/// <summary>
/// The parked check of a transactional write. It stages nothing: the node that started the write sends the write itself
/// after the check passed.
/// </summary>
internal sealed class ParkedWriteCheck : ParkedKeyCheck
{
    /// <param name="item">The item to check. Owned by this object: the caller built it for this check.</param>
    /// <param name="sendToActor">Sends a message to the mailbox of the actor the check parks on.</param>
    internal ParkedWriteCheck(
        HLCTimestamp transactionId,
        KahunaSetKeyValueRequestItem item,
        int partitionId,
        KeyValueReplyRef reply,
        long limitTick,
        Action<KeyValueRequest> sendToActor)
        : base(transactionId, item.Key!, item.IntentWaitHoldsLocks, reply, limitTick, sendToActor)
    {
        Item = item;
        PartitionId = partitionId;
    }

    internal KahunaSetKeyValueRequestItem Item { get; }

    internal int PartitionId { get; }

    internal override bool IsShared => false;

    internal override bool KeepsLine => false;

    internal override WriteWaitMetrics Metrics => WriteWaitMetrics.Writes;
}
