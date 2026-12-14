
using Kahuna;
using Kahuna.Server.Configuration;
using Kahuna.Server.KeyValues;
using Kahuna.Server.KeyValues.Handlers;
using Kahuna.Server.KeyValues.Ranges;
using Kahuna.Server.Time;
using Kahuna.Shared.KeyValue;
using Kahuna.Utils;
using Kommander;
using Kommander.Communication.Memory;
using Kommander.Discovery;
using Kommander.Time;
using Kommander.WAL;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Logging.Abstractions;

namespace Kahuna.Server.Tests;

/// <summary>
/// Covers the predicate/range-lock lifecycle hardening:
///   • prefix-lock acquisition is atomic — a mid-loop replication conflict rolls back every write
///     intent it stamped, so no key in the bucket is left holding a stray intent and the prefix
///     record is never installed;
///   • expired range locks are pruned on acquire and before export, so an abandoned lock neither
///     blocks a fresh acquire nor is carried into a split/merge transfer set as if it were live.
/// </summary>
public sealed class TestPredicateLockLifecycle : RaftTrackingTest
{
    /// <summary>
    /// A finite lease begins when the actor accepts the lock, not when the transaction started.
    /// Otherwise a long-running transaction can receive a successful lock that is already stale.
    /// </summary>
    [Fact]
    public async Task PositiveDurationLock_AcquiredLate_StillHasFutureDeadline()
    {
        (KeyValueContext context, RaftManager raft) = CreateContext(CreateConfiguration());
        HLCTimestamp now = raft.HybridLogicalClock.TrySendOrLocalEvent(raft.GetLocalNodeId());
        HLCTimestamp oldTransaction = now - 60_000;
        InsertEntry(context, "late/key", now);

        TryAcquireExclusiveLockHandler point = new(context);
        KeyValueResponse acquired = await point.Execute(BuildRequest(
            KeyValueRequestType.TryAcquireExclusiveLock, oldTransaction, "late/key", 10_000));

        Assert.Equal(KeyValueResponseType.Locked, acquired.Type);
        Assert.True(context.Store.Get("late/key")!.WriteIntent!.Expires > now);
    }

    /// <summary>
    /// A zero-duration transaction lock is session-owned rather than immediately expired. Point,
    /// prefix, and range acquisition must all store the same sentinel and reject a competing owner
    /// until the original transaction explicitly releases the lock.
    /// </summary>
    [Fact]
    public async Task ZeroDurationLocks_RemainOwnedUntilTransactionRelease()
    {
        (KeyValueContext context, RaftManager raft) = CreateContext(CreateConfiguration());
        HLCTimestamp owner = raft.HybridLogicalClock.TrySendOrLocalEvent(raft.GetLocalNodeId());
        HLCTimestamp contender = raft.HybridLogicalClock.TrySendOrLocalEvent(raft.GetLocalNodeId());

        InsertEntry(context, "point/key", owner);
        TryAcquireExclusiveLockHandler point = new(context);
        KeyValueResponse pointOwned = await point.Execute(BuildRequest(
            KeyValueRequestType.TryAcquireExclusiveLock, owner, "point/key", 0));
        KeyValueResponse pointDenied = await point.Execute(BuildRequest(
            KeyValueRequestType.TryAcquireExclusiveLock, contender, "point/key", 0));

        Assert.Equal(KeyValueResponseType.Locked, pointOwned.Type);
        Assert.Equal(HLCTimestamp.Zero, context.Store.Get("point/key")!.WriteIntent!.Expires);
        Assert.Equal(KeyValueResponseType.AlreadyLocked, pointDenied.Type);

        InsertEntry(context, "prefix/a", owner);
        TryAcquireExclusivePrefixLockHandler prefix = new(context);
        KeyValueResponse prefixOwned = prefix.Execute(BuildRequest(
            KeyValueRequestType.TryAcquireExclusivePrefixLock, owner, "prefix", 0));
        KeyValueResponse prefixDenied = prefix.Execute(BuildRequest(
            KeyValueRequestType.TryAcquireExclusivePrefixLock, contender, "prefix", 0));

        Assert.Equal(KeyValueResponseType.Locked, prefixOwned.Type);
        Assert.Equal(HLCTimestamp.Zero, context.LocksByPrefix["prefix"].Expires);
        Assert.Equal(HLCTimestamp.Zero, context.Store.Get("prefix/a")!.WriteIntent!.Expires);
        Assert.Equal(KeyValueResponseType.AlreadyLocked, prefixDenied.Type);

        InsertEntry(context, "range/a", owner);
        TryAcquireExclusiveRangeLockHandler range = new(context);
        KeyValueResponse rangeOwned = range.Execute(BuildRangeRequest(
            owner, "range", "range/a", "range/z", 0));
        KeyValueResponse rangeDenied = range.Execute(BuildRangeRequest(
            contender, "range", "range/a", "range/z", 0));

        Assert.Equal(KeyValueResponseType.Locked, rangeOwned.Type);
        Assert.Equal(HLCTimestamp.Zero, context.LocksByRange["range"].Single().Expires);
        Assert.Equal(HLCTimestamp.Zero, context.Store.Get("range/a")!.WriteIntent!.Expires);
        Assert.Equal(KeyValueResponseType.AlreadyLocked, rangeDenied.Type);
    }

    /// <summary>
    /// No session can own a lock past the session-owned ceiling, so a longer explicit deadline only lets a caller
    /// pin a key for as long as an int of milliseconds allows. Point, prefix and range acquisition must all cut
    /// such a deadline to the ceiling, and a re-acquire by the same owner (the renewal path) must cut it again.
    /// </summary>
    [Fact]
    public async Task FarFutureLocks_AreCutToTheSessionOwnedCeiling()
    {
        (KeyValueContext context, RaftManager raft) = CreateContext(CreateConfiguration());
        int ceilingMs = context.SessionOwnedIntentCeilingMs;
        Assert.True(ceilingMs > 0);

        HLCTimestamp owner = raft.HybridLogicalClock.TrySendOrLocalEvent(raft.GetLocalNodeId());
        HLCTimestamp now = raft.HybridLogicalClock.TrySendOrLocalEvent(raft.GetLocalNodeId());

        void AssertCut(HLCTimestamp expires)
        {
            double leftMs = (expires - now).TotalMilliseconds;
            Assert.InRange(leftMs, 1, ceilingMs + 1_000);
        }

        InsertEntry(context, "point/key", owner);
        TryAcquireExclusiveLockHandler point = new(context);
        Assert.Equal(KeyValueResponseType.Locked, (await point.Execute(BuildRequest(
            KeyValueRequestType.TryAcquireExclusiveLock, owner, "point/key", int.MaxValue))).Type);
        AssertCut(context.Store.Get("point/key")!.WriteIntent!.Expires);

        Assert.Equal(KeyValueResponseType.Locked, (await point.Execute(BuildRequest(
            KeyValueRequestType.TryAcquireExclusiveLock, owner, "point/key", int.MaxValue))).Type);
        AssertCut(context.Store.Get("point/key")!.WriteIntent!.Expires);

        InsertEntry(context, "prefix/a", owner);
        TryAcquireExclusivePrefixLockHandler prefix = new(context);
        Assert.Equal(KeyValueResponseType.Locked, prefix.Execute(BuildRequest(
            KeyValueRequestType.TryAcquireExclusivePrefixLock, owner, "prefix", int.MaxValue)).Type);
        AssertCut(context.LocksByPrefix["prefix"].Expires);
        AssertCut(context.Store.Get("prefix/a")!.WriteIntent!.Expires);

        Assert.Equal(KeyValueResponseType.Locked, prefix.Execute(BuildRequest(
            KeyValueRequestType.TryAcquireExclusivePrefixLock, owner, "prefix", int.MaxValue)).Type);
        AssertCut(context.LocksByPrefix["prefix"].Expires);

        InsertEntry(context, "range/a", owner);
        TryAcquireExclusiveRangeLockHandler range = new(context);
        long tickBefore = Environment.TickCount64;
        Assert.Equal(KeyValueResponseType.Locked, range.Execute(BuildRangeRequest(
            owner, "range", "range/a", "range/z", int.MaxValue)).Type);

        KeyValueRangeLock rangeLock = context.LocksByRange["range"].Single();
        AssertCut(rangeLock.Expires);
        AssertCut(context.Store.Get("range/a")!.WriteIntent!.Expires);
        Assert.InRange(rangeLock.LeaseEndsAtTick, tickBefore + 1, Environment.TickCount64 + ceilingMs);

        Assert.Equal(KeyValueResponseType.Locked, range.Execute(BuildRangeRequest(
            owner, "range", "range/a", "range/z", int.MaxValue)).Type);
        AssertCut(context.LocksByRange["range"].Single().Expires);
    }

    [Fact]
    public async Task PrefixLockAcquire_FailsMidLoop_StrandsNoIntents()
    {
        (KeyValueContext context, RaftManager raft) = CreateContext(CreateConfiguration());
        HLCTimestamp now = raft.HybridLogicalClock.TrySendOrLocalEvent(raft.GetLocalNodeId());
        HLCTimestamp live = now + 60_000;

        // Three keys in one bucket, walked in ordinal order. The last one is mid-replication, so the
        // acquire must abort after already stamping the first two — the exact strand scenario.
        InsertEntry(context, "orders/a", now);
        InsertEntry(context, "orders/b", now);
        KeyValueEntry blocked = InsertEntry(context, "orders/c", now);
        blocked.ReplicationIntent = new KeyValueReplicationIntent { ProposalId = 1, Expires = live };

        HLCTimestamp prefixTx = raft.HybridLogicalClock.TrySendOrLocalEvent(raft.GetLocalNodeId());
        TryAcquireExclusivePrefixLockHandler acquire = new(context);

        KeyValueResponse response = acquire.Execute(BuildRequest(
            KeyValueRequestType.TryAcquireExclusivePrefixLock, prefixTx, key: "orders", expiresMs: 10_000));

        Assert.Equal(KeyValueResponseType.WaitingForReplication, response.Type);

        // Rollback: neither earlier key retains an intent, and the prefix record was never installed.
        Assert.Null(context.Store.Get("orders/a")!.WriteIntent);
        Assert.Null(context.Store.Get("orders/b")!.WriteIntent);
        Assert.False(context.LocksByPrefix.ContainsKey("orders"));

        // A subsequent unrelated lock on a rolled-back key is not blocked by a stranded intent.
        HLCTimestamp otherTx = raft.HybridLogicalClock.TrySendOrLocalEvent(raft.GetLocalNodeId());
        TryAcquireExclusiveLockHandler singleKey = new(context);
        KeyValueResponse follow = await singleKey.Execute(BuildRequest(
            KeyValueRequestType.TryAcquireExclusiveLock, otherTx, key: "orders/a", expiresMs: 10_000,
            durability: KeyValueDurability.Ephemeral));

        Assert.Equal(KeyValueResponseType.Locked, follow.Type);
    }

    [Fact]
    public void ExpiredRangeLocks_ArePruned_OnAccessAndExport()
    {
        (KeyValueContext context, RaftManager raft) = CreateContext(CreateConfiguration());
        HLCTimestamp now = raft.HybridLogicalClock.TrySendOrLocalEvent(raft.GetLocalNodeId());
        HLCTimestamp expired = new(now.N, TimeSpan.FromSeconds(1).Ticks, now.C);
        HLCTimestamp live = now + 60_000;

        // Lock identities are pure identity, unrelated to the Expires field below. Place them an
        // hour past `now` so the real-clock freshTx (a few ms after `now`) can never collide with
        // one of them — a 1-2 ms offset here was flaky when the wall clock ticked between calls.
        HLCTimestamp abandonedTx = now + 3_600_000;
        HLCTimestamp holderTx = now + 3_600_001;

        // ── Pruned on acquire ──────────────────────────────────────────────────────────────
        // "acc" holds an expired lock over [a,m) and a live lock over [p,z). A fresh acquire whose
        // range overlaps only the expired lock must succeed (the stale lock is pruned, not merely
        // skipped) and the expired entry must be gone from the live list afterwards.
        context.LocksByRange["acc"] =
        [
            RangeLock(abandonedTx, expired, "acc/a", "acc/m"),
            RangeLock(holderTx, live, "acc/p", "acc/z"),
        ];

        HLCTimestamp freshTx = raft.HybridLogicalClock.TrySendOrLocalEvent(raft.GetLocalNodeId());
        TryAcquireExclusiveRangeLockHandler acquire = new(context);
        KeyValueResponse acquired = acquire.Execute(BuildRangeRequest(
            freshTx, key: "acc", startKey: "acc/b", endKey: "acc/f", expiresMs: 10_000));

        Assert.Equal(KeyValueResponseType.Locked, acquired.Type);
        List<KeyValueRangeLock> accLocks = context.LocksByRange["acc"];
        Assert.DoesNotContain(accLocks, l => l.TransactionId == abandonedTx);
        Assert.Contains(accLocks, l => l.TransactionId == holderTx);
        Assert.Contains(accLocks, l => l.TransactionId == freshTx);

        // ── Pruned on export ───────────────────────────────────────────────────────────────
        // The transfer snapshot (GetRangeLocks) must never carry an expired lock as if it were live,
        // and the live list must be pruned as a side effect of the export.
        context.LocksByRange["exp"] =
        [
            RangeLock(abandonedTx, expired, "exp/a", "exp/m"),
            RangeLock(holderTx, live, "exp/p", "exp/z"),
        ];

        GetRangeLocksHandler export = new(context);
        KeyValueResponse snapshot = export.Execute(BuildRequest(
            KeyValueRequestType.GetRangeLocks, HLCTimestamp.Zero, key: "exp", expiresMs: 0));

        Assert.NotNull(snapshot.RangeLockList);
        Assert.DoesNotContain(snapshot.RangeLockList!, l => l.TransactionId == abandonedTx);
        Assert.Contains(snapshot.RangeLockList!, l => l.TransactionId == holderTx);
        Assert.DoesNotContain(context.LocksByRange["exp"], l => l.TransactionId == abandonedTx);
    }

    /// <summary>
    /// An extend rewrites the entry's expiry, so a foreign range lock has to block it exactly as it
    /// blocks a set or a delete. It did not: the extend path checked only the per-key write intent,
    /// which a range-lock acquire stamps on the keys that happen to be resident — so an extend on a
    /// key that lived only on disk slipped straight through the lock, including the lock a range
    /// split holds while it moves the range's contents to another partition.
    /// </summary>
    [Fact]
    public async Task ExtendOfKeyUnderForeignRangeLock_IsRefused()
    {
        (KeyValueContext context, RaftManager raft) = CreateContext(CreateConfiguration());
        HLCTimestamp now = raft.HybridLogicalClock.TrySendOrLocalEvent(raft.GetLocalNodeId());

        HLCTimestamp holderTx = now + 3_600_000;
        InsertEntry(context, "ext/key", now);

        context.LocksByRange["ext"] = [RangeLock(holderTx, now + 60_000, "ext/a", "ext/z")];

        TryExtendHandler extend = new(context);

        KeyValueResponse foreign = await extend.Execute(BuildRequest(
            KeyValueRequestType.TryExtend, HLCTimestamp.Zero, key: "ext/key", expiresMs: 10_000));

        Assert.Equal(KeyValueResponseType.MustRetry, foreign.Type);

        // The lock's own holder is not blocked by it.
        KeyValueResponse owner = await extend.Execute(BuildRequest(
            KeyValueRequestType.TryExtend, holderTx, key: "ext/key", expiresMs: 10_000));

        Assert.Equal(KeyValueResponseType.Extended, owner.Type);
    }

    // ── helpers ──────────────────────────────────────────────────────────────────────────

    private static KeyValueEntry InsertEntry(KeyValueContext context, string key, HLCTimestamp now)
    {
        int slash = key.LastIndexOf('/');
        KeyValueEntry entry = new()
        {
            Value = [1],
            State = KeyValueState.Set,
            Bucket = slash == -1 ? null : key[..slash],
            Revision = 0,
            FlushedRevision = 0,
            LastUsed = now,
            LastModified = now,
            Expires = HLCTimestamp.Zero
        };
        context.InsertStoreEntry(key, entry);
        return entry;
    }

    private static KeyValueRangeLock RangeLock(HLCTimestamp tx, HLCTimestamp expires, string startKey, string endKey) => new()
    {
        TransactionId = tx,
        Expires = expires,
        StartKey = startKey,
        StartInclusive = true,
        EndKey = endKey,
        EndInclusive = false,
        Mode = RangeLockMode.Exclusive
    };

    private static KeyValueRequest BuildRequest(
        KeyValueRequestType type, HLCTimestamp transactionId, string key, int expiresMs,
        KeyValueDurability durability = KeyValueDurability.Ephemeral)
        => new(type, transactionId, HLCTimestamp.Zero, key, null, null, -1, KeyValueFlags.None,
            expiresMs, HLCTimestamp.Zero, durability, 0, 0, default);

    private static KeyValueRequest BuildRangeRequest(
        HLCTimestamp transactionId, string key, string startKey, string endKey, int expiresMs)
    {
        KeyValueRequest request = BuildRequest(
            KeyValueRequestType.TryAcquireExclusiveRangeLock, transactionId, key, expiresMs);
        request.StartKey = startKey;
        request.StartInclusive = true;
        request.EndKey = endKey;
        request.EndInclusive = false;
        request.RangeLockMode = RangeLockMode.Exclusive;
        return request;
    }

    private (KeyValueContext, RaftManager) CreateContext(KahunaConfiguration config)
    {
        KeyValueStore store = new();
        ILogger<IKahuna> logger = NullLogger<IKahuna>.Instance;
        ILogger<IRaft> raftLogger = NullLogger<IRaft>.Instance;

        RaftManager raft = new(
            new RaftConfiguration
            {
                NodeName = "predicate-lock-test",
                NodeId = 1,
                Host = "localhost",
                Port = 0,
                InitialPartitions = 1,
                EnableQuiescence = false, PartitionExecutorPoolSize = 1
            },
            new StaticDiscovery([]),
            new InMemoryWAL(raftLogger),
            new InMemoryCommunication(),
            new HybridLogicalClock(),
            raftLogger
        );

        KeyValueContext context = new(
            null!,
            store,
            new Dictionary<string, KeyValueWriteIntent>(),
            new Dictionary<string, List<KeyValueRangeLock>>(),
            new Dictionary<int, KeyValueProposal>(),
            null!,
            null!,
            null!,
            raft,
            raft.ReadScheduler,
            new KeySpaceRegistry(),
            new RangeMapStore(NodeClock.System, Track(raft), null, null, logger),
            config,
            logger
        );

        return (context, raft);
    }

    private static KahunaConfiguration CreateConfiguration()
    {
        return ConfigurationValidator.Validate(new()
        {
            LocksWorkers = 1,
            KeyValueWorkers = 1,
            BackgroundWriterWorkers = 1,
            Storage = "memory",
            CacheEntryTtl = TimeSpan.FromMinutes(5),
            CacheEntriesToRemove = 1000,
            MaxEntriesPerActor = 50_000,
            MaxBytesPerActor = 256L * 1024 * 1024,
            CollectBatchMax = 1000,
            RevisionRetention = 16
        });
    }
}
