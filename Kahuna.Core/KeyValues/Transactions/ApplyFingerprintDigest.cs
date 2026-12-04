using System.IO.Hashing;
using System.Runtime.InteropServices;
using Kommander.Time;

namespace Kahuna.Server.KeyValues.Transactions;

/// <summary>
/// The terms of the digests in the apply fingerprint. A digest is the wrapping sum of one term for each element
/// of a set, so it does not depend on the order in which the elements were added or walked. When an element
/// changes, the digest moves by the difference between its new term and its old term. Two replicas that hold
/// the same committed heads and the same live intents hold the same digests.
///
/// <para>The key hash has a fixed seed. Replicas run in different processes, and they must compute the same
/// term for the same element. The seeded hash of <see cref="Kahuna.Utils.OrdinalShardHasher"/> is different in each
/// process, so it cannot be used here.</para>
/// </summary>
internal static class ApplyFingerprintDigest
{
    private const ulong RevisionMultiplier = 0x9E3779B97F4A7C15UL;

    private const ulong EpochMultiplier = 0xC2B2AE3D27D4EB4FUL;

    /// <summary>The hash of a key, the same in every process.</summary>
    public static ulong KeyHash(string key) => XxHash3.HashToUInt64(MemoryMarshal.AsBytes(key.AsSpan()));

    /// <summary>The term of a committed head: its key and its revision.</summary>
    public static ulong HeadTerm(ulong keyHash, long revision) =>
        Mix(keyHash ^ unchecked((ulong)revision * RevisionMultiplier));

    /// <summary>The term of a live intent: its key, its transaction attempt and its staged revision. The
    /// resolution and the validated base are not part of it.</summary>
    public static ulong IntentTerm(string key, HLCTimestamp transactionId, long epoch, long revision)
    {
        ulong hash = Mix(KeyHash(key) ^ unchecked((ulong)revision * RevisionMultiplier));
        hash = Mix(hash ^ unchecked((ulong)epoch * EpochMultiplier));
        hash = Mix(hash ^ unchecked((ulong)transactionId.L));
        return Mix(hash ^ (((ulong)(uint)transactionId.N << 32) | transactionId.C));
    }

    /// <summary>The finalizer of SplitMix64: every input bit changes about half of the output bits.</summary>
    private static ulong Mix(ulong value)
    {
        unchecked
        {
            value ^= value >> 30;
            value *= 0xBF58476D1CE4E5B9UL;
            value ^= value >> 27;
            value *= 0x94D049BB133111EBUL;
            value ^= value >> 31;
            return value;
        }
    }
}
