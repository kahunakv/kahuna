using Kahuna.Shared.KeyValue;
using Kommander.Time;

using static Kahuna.Server.Tests.WriteWaitCalls;

namespace Kahuna.Server.Tests;

/// <summary>The calls that the tests of a waiting lock request share: registered range locks on one key through
/// <see cref="IKahuna"/>.</summary>
internal static class LockWaitCalls
{
    internal static string SpaceOf(string key) => key[..key.LastIndexOf('/')];

    /// <summary>Asks for a lock on one key, with a wait limit that no test reaches unless a wake is lost.</summary>
    internal static Task<(KeyValueResponseType Type, HLCTimestamp Holder)> Lock(
        IKahuna kahuna, TransactionHandle tx, string key, RangeLockMode mode, CancellationToken ct,
        int waitMs = LongWaitMs, bool holdsLocks = false, int expiresMs = 30_000) =>
        kahuna.LocateAndTryAcquireRangeLock(
            tx.TransactionId, SpaceOf(key), key, true, key, true, expiresMs, KeyValueDurability.Persistent, mode, ct,
            tx.CoordinatorKey, TransactionOperationId.NewRandom(), new KeyValueIntentWait(waitMs, holdsLocks));

    /// <summary>Takes a lock that does not wait, as the transaction that holds the key in a test.</summary>
    internal static async Task HoldLock(
        IKahuna kahuna, TransactionHandle tx, string key, RangeLockMode mode, CancellationToken ct, int expiresMs = 30_000) =>
        AssertLocked(await BaseCluster.RetryOnMustRetryAsync(
            () => Lock(kahuna, tx, key, mode, ct, waitMs: 0, expiresMs: expiresMs), static answer => answer.Type));

    internal static void AssertLocked((KeyValueResponseType Type, HLCTimestamp Holder) answer) =>
        Assert.True(answer.Type == KeyValueResponseType.Locked, $"the lock request answered {answer.Type} for the holder {answer.Holder}");

    internal static void AssertRefusedBy(TransactionHandle holder, (KeyValueResponseType Type, HLCTimestamp Holder) answer)
    {
        Assert.Equal(KeyValueResponseType.AlreadyLocked, answer.Type);
        Assert.Equal(holder.TransactionId, answer.Holder);
    }

    internal static async Task<TransactionHandle> StartLocking(IKahuna kahuna, string coordinatorKey, CancellationToken ct, int clientLeaseMs = 0) =>
        await Start(kahuna, coordinatorKey, ct, clientLeaseMs, KeyValueTransactionLocking.Pessimistic);
}
