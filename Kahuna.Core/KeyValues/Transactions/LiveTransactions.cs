using System.Collections.Concurrent;

using Kommander.Time;

namespace Kahuna.Server.KeyValues.Transactions;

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
/// </summary>
internal sealed class LiveTransactions
{
    private readonly ConcurrentDictionary<HLCTimestamp, byte> open = new();

    internal void Opened(HLCTimestamp transactionId) => open.TryAdd(transactionId, 0);

    internal void Closed(HLCTimestamp transactionId) => open.TryRemove(transactionId, out _);

    internal bool IsOpen(HLCTimestamp transactionId) => open.ContainsKey(transactionId);
}
