
/**
 * This file is part of Kahuna
 *
 * For the full copyright and license information, please view the LICENSE.txt
 * file that was distributed with this source code.
 */

using System.Collections.Concurrent;
using Kahuna.Shared.Communication.Native;

namespace Kahuna.Communication.External.Native;

/// <summary>
/// The open native connections of a node. The leave path of the cluster services uses it to send GoAway on
/// each connection, so the clients move their requests to other nodes before this node goes away.
/// </summary>
public sealed class NativeConnectionRegistry
{
    private readonly ConcurrentDictionary<NativeServerConnection, byte> connections = new();

    internal void Add(NativeServerConnection connection) => connections.TryAdd(connection, 0);

    internal void Remove(NativeServerConnection connection) => connections.TryRemove(connection, out _);

    /// <summary>The number of open connections.</summary>
    public int Count => connections.Count;

    /// <summary>Sends GoAway with <paramref name="reason"/> on each open connection.</summary>
    public void GoAwayAll(NativeGoAwayReason reason)
    {
        foreach (NativeServerConnection connection in connections.Keys)
            connection.GoAway(reason);
    }
}
