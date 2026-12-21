/**
 * This file is part of Kahuna
 *
 * For the full copyright and license information, please view the LICENSE.txt
 * file that was distributed with this source code.
 */

namespace Kahuna.Client;

/// <summary>The transport a <see cref="KahunaClient"/> builds when it is given no communication object.</summary>
public enum KahunaTransport
{
    /// <summary>gRPC for every operation.</summary>
    Grpc,

    /// <summary>
    /// The native client protocol for the unary key/value, lock and sequence operations to each node that advertises a
    /// native endpoint; gRPC for everything else.
    /// </summary>
    Native
}
