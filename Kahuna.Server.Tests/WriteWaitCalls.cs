using System.Text;
using Kahuna.Server.KeyValues;
using Kahuna.Server.KeyValues.Transactions.Data;
using Kahuna.Shared.KeyValue;
using Kommander.Time;

namespace Kahuna.Server.Tests;

/// <summary>The calls that the tests of a waiting write share: registered transactional operations through <see cref="IKahuna"/>.</summary>
internal static class WriteWaitCalls
{
    /// <summary>A wait limit that no test reaches unless a wake is lost.</summary>
    internal const int LongWaitMs = 10_000;

    internal static async Task<TransactionHandle> Start(
        IKahuna kahuna, string coordinatorKey, CancellationToken ct, int clientLeaseMs = 0,
        KeyValueTransactionLocking locking = KeyValueTransactionLocking.Optimistic)
    {
        for (int attempt = 0; ; attempt++)
        {
            (KeyValueResponseType type, TransactionHandle handle) = await kahuna.LocateAndStartTransaction(
                new KeyValueTransactionOptions { CoordinatorKey = coordinatorKey, Timeout = 60_000, ClientLeaseMs = clientLeaseMs, Locking = locking }, ct);

            if (type == KeyValueResponseType.Set)
                return handle;

            Assert.True(attempt < 100, $"could not start a transaction: {type}");
            await Task.Delay(50, ct);
        }
    }

    internal static KahunaSetKeyValueRequestItem Item(
        TransactionHandle tx, string key, string value, int waitMs = LongWaitMs, bool holdsLocks = false,
        KeyValueFlags flags = KeyValueFlags.Set, long compareRevision = -1) => new()
    {
        TransactionId = tx.TransactionId,
        Key = key,
        Value = Encoding.UTF8.GetBytes(value),
        CompareRevision = compareRevision,
        Flags = compareRevision >= 0 ? flags | KeyValueFlags.SetIfEqualToRevision : flags,
        Durability = KeyValueDurability.Persistent,
        IntentWaitMs = waitMs,
        IntentWaitHoldsLocks = holdsLocks
    };

    internal static Task<List<KahunaSetKeyValueResponseItem>> SetMany(
        IKahuna kahuna, TransactionHandle tx, CancellationToken ct, params KahunaSetKeyValueRequestItem[] items) =>
        kahuna.LocateAndTrySetManyKeyValue([.. items], ct, tx.CoordinatorKey, TransactionOperationId.NewRandom());

    internal static async Task<KahunaSetKeyValueResponseItem> SetOne(
        IKahuna kahuna, TransactionHandle tx, KahunaSetKeyValueRequestItem item, CancellationToken ct) =>
        Assert.Single(await SetMany(kahuna, tx, ct, item));

    internal static Task<List<KahunaDeleteKeyValueResponseItem>> DeleteMany(
        IKahuna kahuna, TransactionHandle tx, int waitMs, KeyValueFlags flags, CancellationToken ct, params string[] keys) =>
        kahuna.LocateAndTryDeleteManyKeyValue(
            [.. keys.Select(key => new KahunaDeleteKeyValueRequestItem
            {
                TransactionId = tx.TransactionId, Key = key, Durability = KeyValueDurability.Persistent, Flags = flags,
                IntentWaitMs = waitMs
            })],
            ct, tx.CoordinatorKey, TransactionOperationId.NewRandom());

    /// <summary>Stages one write that does not wait, as the transaction that holds the key in a test.</summary>
    internal static async Task Hold(IKahuna kahuna, TransactionHandle tx, string key, string value, CancellationToken ct) =>
        Assert.Equal(KeyValueResponseType.Set, (await SetOne(kahuna, tx, Item(tx, key, value, waitMs: 0), ct)).Type);

    /// <summary>Commits one value outside a transaction, and returns its revision.</summary>
    internal static async Task<long> Seed(IKahuna kahuna, string key, string value, CancellationToken ct)
    {
        (KeyValueResponseType type, long revision, _) = await BaseCluster.RetryOnMustRetryAsync(
            () => kahuna.LocateAndTrySetKeyValue(
                HLCTimestamp.Zero, key, Encoding.UTF8.GetBytes(value), null, -1, KeyValueFlags.Set, 0, KeyValueDurability.Persistent, ct),
            static answer => answer.Type);

        Assert.Equal(KeyValueResponseType.Set, type);
        return revision;
    }

    /// <summary>Reads a key in a transaction. The pin of the read reaches the actor before the call returns or soon after.</summary>
    internal static async Task ReadAndPin(IKahuna kahuna, TransactionHandle tx, string key, CancellationToken ct)
    {
        (KeyValueResponseType type, _) = await kahuna.LocateAndTryGetValue(
            tx.TransactionId, key, -1, HLCTimestamp.Zero, KeyValueDurability.Persistent, ct,
            tx.CoordinatorKey, TransactionOperationId.NewRandom());

        Assert.Equal(KeyValueResponseType.Get, type);
        await Task.Delay(100, ct);
    }

    internal static async Task<(string? Value, long Revision)> Read(IKahuna kahuna, string key, CancellationToken ct)
    {
        (KeyValueResponseType type, ReadOnlyKeyValueEntry? entry) = await BaseCluster.RetryOnMustRetryAsync(
            () => kahuna.LocateAndTryGetValue(HLCTimestamp.Zero, key, -1, HLCTimestamp.Zero, KeyValueDurability.Persistent, ct).AsTask(),
            static answer => answer.Item1);

        return type == KeyValueResponseType.Get ? (Encoding.UTF8.GetString(entry!.Value!), entry.Revision) : (null, -1);
    }

    internal static async Task Commit(IKahuna kahuna, TransactionHandle tx, CancellationToken ct)
    {
        TransactionCommitAnswer answer = await BaseCluster.RetryOnMustRetryAsync(
            () => kahuna.LocateAndCommitTransaction(tx, ct), static answer => answer.Type);

        Assert.True(answer.Type == KeyValueResponseType.Committed, $"the commit answered {answer.Type}: {answer.Reason}");
    }

    internal static async Task Rollback(IKahuna kahuna, TransactionHandle tx, CancellationToken ct) =>
        Assert.Equal(KeyValueResponseType.RolledBack, await BaseCluster.RetryOnMustRetryAsync(
            () => kahuna.LocateAndRollbackTransaction(tx, ct), static type => type));

    /// <summary>The write checks parked on the persistent actors of a node.</summary>
    internal static int ParkedOn(IKahuna kahuna)
    {
        int parked = 0;

        foreach (var instance in ((KahunaManager)kahuna).KeyValues.PersistentInstances)
            parked += ((KeyValueActor)instance.Runner.Actor!).ParkedWriteChecksCount;

        return parked;
    }

    /// <summary>Waits until exactly <paramref name="count"/> write checks are parked on the nodes together.</summary>
    internal static async Task UntilParked(int count, CancellationToken ct, params IKahuna[] nodes)
    {
        long deadline = Environment.TickCount64 + 20_000;

        while (nodes.Sum(ParkedOn) != count)
        {
            Assert.True(Environment.TickCount64 < deadline, $"{nodes.Sum(ParkedOn)} write checks are parked, not {count}");
            await Task.Delay(5, ct);
        }
    }

    /// <summary>Gives a write time to answer if it did not wait, and asserts that it did not.</summary>
    internal static async Task AssertStillWaits(Task write, CancellationToken ct)
    {
        await Task.Delay(300, ct);
        Assert.False(write.IsCompleted, "the write answered while the key was not free");
    }

    internal static Task<T> Soon<T>(this Task<T> task, CancellationToken ct) => task.WaitAsync(TimeSpan.FromSeconds(8), ct);
}
