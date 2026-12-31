using Kahuna.Shared.KeyValue;
using Kommander.Time;

namespace Kahuna.Server.KeyValues.Handlers;

/// <summary>Why a lock request on one key is refused now.</summary>
/// <param name="Type">The answer of the request.</param>
/// <param name="Holder">The transaction that refuses it, or Zero.</param>
/// <param name="Reason">What a wait for the key waits for.</param>
/// <param name="HolderDecided">Whether the holder is decided and only its settlement is open. The acquire of the lock can
/// settle such a holder itself, so a wait does not have to last until somebody else does.</param>
internal readonly record struct LockRefusal(KeyValueResponseType Type, HLCTimestamp Holder, WriteWaitReason Reason, bool HolderDecided = false);

/// <summary>
/// The parked check of a Shared or Exclusive range lock on one key. It takes no lock. A lock of a caller that went away
/// would stay until its lease ends, so only the node that started the request asks for the lock again.
/// </summary>
internal sealed class ParkedLockCheck : ParkedKeyCheck
{
    /// <param name="request">The lock request to check. Owned by this object: it is not pooled.</param>
    /// <param name="keySpace">The key space the lock would be recorded under.</param>
    /// <param name="holdsLocks">Whether the transaction already holds a write intent or a lock on some key.</param>
    /// <param name="sendToActor">Sends a message to the mailbox of the actor the check parks on.</param>
    internal ParkedLockCheck(
        KeyValueRequest request, string keySpace, bool holdsLocks, KeyValueReplyRef reply, long limitTick, Action<KeyValueRequest> sendToActor)
        : base(request.TransactionId, request.StartKey!, holdsLocks, reply, limitTick, sendToActor)
    {
        Request = request;
        KeySpace = keySpace;
    }

    internal KeyValueRequest Request { get; }

    internal string KeySpace { get; }

    internal override bool IsShared => Request.RangeLockMode == RangeLockMode.Shared;

    internal override bool KeepsLine => !HoldsLocks;

    internal override WriteWaitMetrics Metrics => WriteWaitMetrics.Locks;
}
