/**
 * This file is part of Kahuna
 *
 * For the full copyright and license information, please view the LICENSE.txt
 * file that was distributed with this source code.
 */

namespace Kahuna.Client.Communication;

/// <summary>
/// The result of a single-key write (set, compare-and-set, delete, extend) through an
/// <see cref="IKahunaCommunication"/> transport: whether the write applied, the revision of the key, the time
/// that the server reported, and the record anchor of the transaction.
///
/// <para><see cref="RecordAnchorKey"/> is the key that places the canonical record of the transaction: its
/// first confirmed persistent modified key. The server answers it from the first confirmed persistent write of
/// an interactive transaction on. Null when the transaction has no anchor yet, for a write outside a
/// transaction, and from a server that does not send it.</para>
///
/// <para>Deconstructs to the <c>(success, revision, timeElapsedMs)</c> triple and converts to and from that
/// tuple, so a caller that reads only the outcome compiles unchanged.</para>
/// </summary>
public readonly record struct KahunaWriteResult(bool Success, long Revision, int TimeElapsedMs, string? RecordAnchorKey = null)
{
    /// <summary>Deconstructs to the outcome, the revision and the elapsed time only.</summary>
    public void Deconstruct(out bool success, out long revision, out int timeElapsedMs)
    {
        success = Success;
        revision = Revision;
        timeElapsedMs = TimeElapsedMs;
    }

    /// <summary>A result with no anchor.</summary>
    public static implicit operator KahunaWriteResult((bool Success, long Revision, int TimeElapsedMs) result) =>
        new(result.Success, result.Revision, result.TimeElapsedMs);

    /// <summary>The outcome, the revision and the elapsed time of the result.</summary>
    public static implicit operator (bool, long, int)(KahunaWriteResult result) =>
        (result.Success, result.Revision, result.TimeElapsedMs);
}
