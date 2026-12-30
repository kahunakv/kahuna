using System.Collections.Concurrent;

using Kommander.Time;

namespace Kahuna.Server.KeyValues.Transactions;

/// <summary>Learns that a transaction it waits for ended (see <see cref="LiveTransactions.NotifyWhenClosed"/>).</summary>
internal interface ITransactionEndListener
{
    /// <summary>Called on the thread that ends the session. Must not block and must not throw.</summary>
    void TransactionEnded();
}

/// <summary>
/// The interactive transactions whose coordinator session is open on this node. A key's actor asks it whether
/// the owner of a read pin is still running: a pin stays on its key after its transaction ends, until the actor
/// learns the outcome or the pin's lifetime passes, so the pin alone does not say.
///
/// <para>The registry belongs to one node: the node's <see cref="TransactionCoordinator"/> records its sessions
/// here, and the node's key-value actors read it. Nodes that share a process do not share it, because two nodes
/// with the same HLC node id can mint the same transaction id, and the end of one session must not remove the
/// other.</para>
///
/// <para>A transaction whose session is on another node is not known here, and is answered as not live. The
/// callers only use the answer to refuse earlier what would be refused anyway, so a wrong "not live" costs a later
/// refusal and never a wrong result.</para>
///
/// <para>A write that waits for such a reader registers for its end. Every session end looks at the count of
/// registrations, and takes the lock only when there is one.</para>
/// </summary>
internal sealed class LiveTransactions
{
    private readonly ConcurrentDictionary<HLCTimestamp, byte> open = new();

    private readonly Lock listenersLock = new();

    private readonly Dictionary<HLCTimestamp, List<ITransactionEndListener>> listeners = [];

    private int listenerCount;

    internal void Opened(HLCTimestamp transactionId) => open.TryAdd(transactionId, 0);

    internal void Closed(HLCTimestamp transactionId)
    {
        open.TryRemove(transactionId, out _);

        // Pairs with the increment in NotifyWhenClosed: either this read sees the registration, or the caller that
        // registered sees the session closed when it asks IsOpen next.
        Interlocked.MemoryBarrier();

        if (Volatile.Read(ref listenerCount) == 0)
            return;

        List<ITransactionEndListener>? ended;

        lock (listenersLock)
        {
            if (!listeners.Remove(transactionId, out ended))
                return;

            Interlocked.Add(ref listenerCount, -ended.Count);
        }

        foreach (ITransactionEndListener listener in ended)
            listener.TransactionEnded();
    }

    internal bool IsOpen(HLCTimestamp transactionId) => open.ContainsKey(transactionId);

    /// <summary>
    /// Calls <paramref name="listener"/> once when the session of <paramref name="transactionId"/> ends on this node.
    /// A session that ended before the registration is not reported: the caller asks <see cref="IsOpen"/> after it
    /// registered.
    /// </summary>
    internal void NotifyWhenClosed(HLCTimestamp transactionId, ITransactionEndListener listener)
    {
        lock (listenersLock)
        {
            if (!listeners.TryGetValue(transactionId, out List<ITransactionEndListener>? waiting))
                listeners[transactionId] = waiting = [];

            waiting.Add(listener);
            Interlocked.Increment(ref listenerCount);
        }
    }

    /// <summary>Withdraws a registration. Does nothing when the end was already reported.</summary>
    internal void StopNotify(HLCTimestamp transactionId, ITransactionEndListener listener)
    {
        lock (listenersLock)
        {
            if (!listeners.TryGetValue(transactionId, out List<ITransactionEndListener>? waiting) || !waiting.Remove(listener))
                return;

            Interlocked.Decrement(ref listenerCount);

            if (waiting.Count == 0)
                listeners.Remove(transactionId);
        }
    }

    /// <summary>The registrations that wait for the end of a session. Test access.</summary>
    internal int ListenerCount => Volatile.Read(ref listenerCount);
}
