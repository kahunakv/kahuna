using System.Collections.Concurrent;
using System.Diagnostics.Metrics;

using Kommander.Time;

using Kahuna.Server.Time;
using Kahuna.Shared.KeyValue;

namespace Kahuna.Server.KeyValues.Transactions;

/// <summary>
/// Holds the registered latest reads of each transaction to one point in time, on the node the transaction
/// issues its reads through.
///
/// <para><b>The problem.</b> The first read of a key by a transaction pins the committed head of that key at the
/// moment of the read. Nothing ties the pins of different keys together. A transaction that reads key A, and then
/// reads key B after another transaction changed both and committed, is handed the old A and the new B: two values
/// that were never committed together. Its commit is refused, because A no longer has the revision it read, but
/// the application has the values before that.</para>
///
/// <para><b>The rule.</b> Each transaction has a floor: a tick of this node's clock, in which there is one moment
/// at which every key it has read held the revision it read. A read of a new key is consistent with the earlier
/// ones when the revision it answered was the committed head in a tick before the floor, and it was answered in a
/// tick after the floor: it then held its revision at that moment too. The actor that answered states since when
/// it has seen that head (<see cref="ReadOnlyKeyValueEntry.HeadSeenTicks"/>) and when it answered
/// (<see cref="ReadOnlyKeyValueEntry.ServedTicks"/>). A tick is coarse, and two stamps in one tick give no order
/// between their events, so a stamp equal to the floor proves nothing. When the actor cannot state its times, or
/// they do not fall on the two sides of the floor, the floor is refreshed: every key, read before or new, is read
/// again, outside the transaction, and must still have the revision the transaction read. Every key was pinned
/// before the moment the refresh starts, and each one kept its revision from its pin to its check after that
/// moment, so all of them held the revisions read at that moment; its tick becomes the floor. If one of them
/// changed, the read is refused.</para>
///
/// <para><b>How the keys are checked.</b> The keys of one key space and one durability are checked with one batched
/// probe, which costs one message to a leader on another node however many keys it carries, and the probes run at the
/// same time. The argument above needs no order between the checks: each one only has to come after the moment the
/// refresh starts. A key that gave no answer is asked again without the keys that answered.</para>
///
/// <para><b>Why the commit timestamp is not used.</b> A key's <c>LastModified</c> is stamped when its write is
/// prepared, before the write becomes the committed head, and by a clock that may belong to another node. A head
/// can therefore become visible after the floor while carrying a stamp below it. The time an actor first saw a
/// head is taken on the answering node's own clock after the head was visible, so it can only be late, which
/// costs a refresh and never hides a change.</para>
///
/// <para><b>Since when a head is the head.</b> The key's actor stamps its node's clock when a committed write is
/// installed as the head, and when it loads or creates the entry. A load stamps late, which costs a refresh and
/// never hides a change. The stamp travels with the published head record, so a read answered from that record
/// on the caller's thread states it too.</para>
///
/// <para><b>What states nothing.</b> A read answered by another node, a missing key, a pin taken from a committed
/// intent the resident head does not include yet. Each of these refreshes. The keys of the first read of a
/// transaction are consistent with each other when there is one key, or when every head was first seen in a tick
/// before the tick of the earliest answer of the batch; otherwise they are checked like the keys of a later
/// read.</para>
///
/// <para><b>What is not judged.</b> A read that the key's actor answered from the transaction's own staged write:
/// a staged value, or the absence that a staged delete or a staged expiry leaves
/// (<see cref="ReadOnlyKeyValueEntry.IsOwnStagedWrite"/>, which a forwarded read carries back). The committed head
/// is still the one below that write, so it would count as a change of the key. An absent key the transaction
/// staged nothing on is judged like any other.</para>
///
/// <para>A transaction asks for the floor when it starts (<c>KeyValueTransactionOptions.ReadFloor</c>). Its state
/// lives in memory on the node that started it and issues its reads, and is dropped when that node commits or
/// rolls the transaction back. A state nobody dropped is removed after
/// <see cref="StaleAfter"/>.</para>
/// </summary>
internal sealed class TransactionReadFloors
{
    private static readonly Meter Meter = new("Kahuna", "1.0");

    /// <summary>
    /// Reads of keys new to their transaction, tagged by <c>outcome</c>: <c>first</c> (nothing read before),
    /// <c>covered</c> (the head was already seen before the floor, no refresh), <c>refreshed</c> (every key was
    /// checked and held), <c>refused</c> (a key changed, or a check gave no answer).
    /// </summary>
    private static readonly Counter<long> Decisions =
        Meter.CreateCounter<long>(
            "kahuna.kv.read_floor.decisions",
            description: "Transactional reads of a new key judged against the transaction's read floor, tagged by outcome.");

    /// <summary>Keys read again, outside the transaction, to refresh a floor.</summary>
    private static readonly Counter<long> RefreshedKeys =
        Meter.CreateCounter<long>(
            "kahuna.kv.read_floor.refreshed_keys",
            description: "Keys re-read to check that a transaction's earlier reads still hold.");

    private static readonly KeyValuePair<string, object?> First = new("outcome", "first");
    private static readonly KeyValuePair<string, object?> Covered = new("outcome", "covered");
    private static readonly KeyValuePair<string, object?> Refreshed = new("outcome", "refreshed");
    private static readonly KeyValuePair<string, object?> Refused = new("outcome", "refused");

    /// <summary>How long a state nobody dropped is kept.</summary>
    private static readonly TimeSpan StaleAfter = TimeSpan.FromMinutes(10);

    private const int SweepEvery = 4096;

    /// <summary>One key a transaction read, as it read it.</summary>
    internal readonly record struct Observation(string Key, KeyValueDurability Durability, bool Exists, long Revision, long HeadSeenTicks, long ServedTicks);

    /// <summary>Reads a key's committed head outside any transaction: whether it exists, and its revision.</summary>
    internal delegate ValueTask<(KeyValueResponseType Type, long Revision)> HeadReader(string key, KeyValueDurability durability, CancellationToken cancellationToken);

    /// <summary>
    /// Reads the committed heads of several keys of one key space outside any transaction, each as
    /// <see cref="HeadReader"/> reads it. Returns one result per key, in order. A result needs no value.
    /// </summary>
    internal delegate Task<KeyValueProbeResult[]> HeadsReader(IReadOnlyList<string> keys, KeyValueDurability durability, CancellationToken cancellationToken);

    /// <summary>How many times a key that gives no answer is asked before it counts as changed.</summary>
    private const int MaxCheckAttempts = 5;

    /// <summary>
    /// Most checks of one refresh that run at the same time. A transaction that read keys of many key spaces has one
    /// check for each, and this keeps one refresh from sending all of them at once.
    /// </summary>
    private const int MaxConcurrentChecks = 8;

    /// <summary>A key of the transaction with what it read, to be checked by a refresh.</summary>
    private readonly record struct HeldKey(string Key, KeyValueDurability Durability, bool Exists, long Revision);

    /// <summary>
    /// Equal for two keys that one probe can carry: the same durability and the same key space. A key with no
    /// <c>'/'</c> is its own key space, so it shares a probe with no other key. Compares the keys in place, so
    /// grouping allocates no key space strings.
    /// </summary>
    private sealed class SameProbeComparer : IEqualityComparer<HeldKey>
    {
        public static readonly SameProbeComparer Instance = new();

        public bool Equals(HeldKey x, HeldKey y)
        {
            int separator = x.Key.LastIndexOf('/');

            return x.Durability == y.Durability
                && separator == y.Key.LastIndexOf('/')
                && KeySpace(x.Key, separator).SequenceEqual(KeySpace(y.Key, separator));
        }

        public int GetHashCode(HeldKey held) =>
            HashCode.Combine(held.Durability, string.GetHashCode(KeySpace(held.Key, held.Key.LastIndexOf('/')), StringComparison.Ordinal));

        private static ReadOnlySpan<char> KeySpace(string key, int separator) => separator < 0 ? key : key.AsSpan(0, separator);
    }

    private sealed class State : IDisposable
    {
        public readonly SemaphoreSlim Gate = new(1, 1);
        public readonly Dictionary<(string, KeyValueDurability), (bool Exists, long Revision)> Keys = [];
        public long FloorTicks;
        public long TouchedTicks;
        public bool Refused;

        // The gate is disposed once, after the state left the table and the last read that had already found it
        // is done with it. Disposing it under a read would fault that read's release, and would leave a read that
        // waits on it waiting for ever.
        private readonly Lock usersLock = new();
        private int users;
        private bool retired;
        private bool disposed;

        /// <summary>
        /// Registers a read that is about to wait on <see cref="Gate"/>. False when the state was already
        /// disposed: the transaction ended on this node, and its reads are no longer held.
        /// </summary>
        public bool TryEnter()
        {
            lock (usersLock)
            {
                if (disposed)
                    return false;

                users++;
                return true;
            }
        }

        /// <summary>Ends a read registered with <see cref="TryEnter"/>, after it released the gate or gave up on it.</summary>
        public void Leave()
        {
            lock (usersLock)
            {
                if (--users != 0 || !retired)
                    return;

                disposed = true;
            }

            Gate.Dispose();
        }

        /// <summary>
        /// Called once the state left the table: disposes the gate now when no read uses it, or leaves that to the
        /// last read that does.
        /// </summary>
        public void Dispose()
        {
            lock (usersLock)
            {
                retired = true;

                if (users != 0 || disposed)
                    return;

                disposed = true;
            }

            Gate.Dispose();
        }
    }

    private readonly ConcurrentDictionary<HLCTimestamp, State> states = new();

    // The node clock: the floor and the first-seen times it is compared with, the stale-state sweep, and the
    // retry wait of a check.
    private readonly NodeClock clock;

    // The most keys one probe may carry.
    private readonly int maxProbeKeys;

    private readonly HeadReader readHead;

    private readonly HeadsReader readHeads;

    private int admissions;

    internal TransactionReadFloors(NodeClock clock, int maxProbeKeys, HeadReader readHead, HeadsReader readHeads)
    {
        this.clock = clock;
        this.maxProbeKeys = Math.Max(1, maxProbeKeys);
        this.readHead = readHead;
        this.readHeads = readHeads;
    }

    /// <summary>Transactions with a tracked floor.</summary>
    internal int Count => states.Count;

    /// <summary>Starts holding the reads of a transaction that asked for a read floor.</summary>
    internal void Track(HLCTimestamp transactionId) => states.TryAdd(transactionId, new State { TouchedTicks = clock.GetTimestamp() });

    /// <summary>Whether the reads of <paramref name="transactionId"/> are held to a floor.</summary>
    internal bool Tracks(HLCTimestamp transactionId) => !states.IsEmpty && states.ContainsKey(transactionId);

    /// <summary>Drops the state of a transaction that ended.</summary>
    internal void Forget(HLCTimestamp transactionId)
    {
        if (states.TryRemove(transactionId, out State? state))
            state.Dispose();
    }

    /// <summary>
    /// Judges the keys one read of <paramref name="transactionId"/> just answered. True when they are consistent
    /// with everything the transaction read before; false when the read must answer <c>Aborted</c>.
    /// </summary>
    internal async ValueTask<bool> Admit(HLCTimestamp transactionId, IReadOnlyList<Observation> observed, CancellationToken cancellationToken)
    {
        if (observed.Count == 0)
            return true;

        if (Interlocked.Increment(ref admissions) % SweepEvery == 0)
            Sweep();

        // A transaction that did not ask, or that this node already ended, is not held.
        if (!states.TryGetValue(transactionId, out State? state) || !state.TryEnter())
            return true;

        try
        {
            return await AdmitHeld(state, observed, cancellationToken).ConfigureAwait(false);
        }
        finally
        {
            state.Leave();
        }
    }

    /// <summary>Judges one read under the transaction's gate, so two reads of one transaction are judged in turn.</summary>
    private async ValueTask<bool> AdmitHeld(State state, IReadOnlyList<Observation> observed, CancellationToken cancellationToken)
    {
        await state.Gate.WaitAsync(cancellationToken).ConfigureAwait(false);

        try
        {
            state.TouchedTicks = clock.GetTimestamp();

            // A transaction refused once stays refused: its earlier reads no longer hold.
            if (state.Refused)
            {
                Decisions.Add(1, Refused);
                return false;
            }

            List<Observation>? fresh = null;

            for (int i = 0; i < observed.Count; i++)
            {
                Observation one = observed[i];

                // A key read before is answered from its pin; the coordinator's read set judges a second answer.
                if (state.Keys.ContainsKey((one.Key, one.Durability)))
                    continue;

                (fresh ??= new(observed.Count - i)).Add(one);
            }

            if (fresh is null)
                return true;

            // Each new key held its revision from the tick its head was first seen, or earlier, to a moment in the
            // tick it was answered. One key held it at that moment. Several keys held theirs together at the start
            // of the tick of the earliest answer when every head was first seen in an earlier tick.
            long latestSeen = 0;
            long earliestServed = long.MaxValue;
            bool known = true;

            for (int i = 0; i < fresh.Count; i++)
            {
                if (fresh[i].HeadSeenTicks <= 0 || fresh[i].ServedTicks <= 0)
                {
                    known = false;
                    break;
                }

                latestSeen = Math.Max(latestSeen, fresh[i].HeadSeenTicks);
                earliestServed = Math.Min(earliestServed, fresh[i].ServedTicks);
            }

            bool together = known && (fresh.Count == 1 || latestSeen < earliestServed);
            bool nothingBefore = state.Keys.Count == 0;

            if (nothingBefore && together)
            {
                state.FloorTicks = earliestServed;
                Remember(state, fresh);
                Decisions.Add(1, First);
                return true;
            }

            // Every new head was the head in a tick before the floor and was answered in a tick after it, so each
            // new key held its revision at the moment of the floor, as every earlier key did.
            if (!nothingBefore && known && state.FloorTicks != 0 && latestSeen < state.FloorTicks && earliestServed > state.FloorTicks)
            {
                Remember(state, fresh);
                Decisions.Add(1, Covered);
                return true;
            }

            // Refresh. Every key below was pinned before this line and is checked after it, the new keys too: a new
            // key that is not checked is not known to hold its revision at this moment.
            long floor = clock.GetTimestamp();
            List<HeldKey> held = new(state.Keys.Count + fresh.Count);

            foreach (KeyValuePair<(string Key, KeyValueDurability Durability), (bool Exists, long Revision)> earlier in state.Keys)
                held.Add(new(earlier.Key.Key, earlier.Key.Durability, earlier.Value.Exists, earlier.Value.Revision));

            for (int i = 0; i < fresh.Count; i++)
                held.Add(new(fresh[i].Key, fresh[i].Durability, fresh[i].Exists, fresh[i].Revision));

            if (!await AllHold(held, cancellationToken).ConfigureAwait(false))
            {
                state.Refused = true;
                Decisions.Add(1, Refused);
                return false;
            }

            state.FloorTicks = floor;
            Remember(state, fresh);
            Decisions.Add(1, nothingBefore ? First : Refreshed);
            return true;
        }
        finally
        {
            state.Gate.Release();
        }
    }

    private static void Remember(State state, List<Observation> fresh)
    {
        for (int i = 0; i < fresh.Count; i++)
            state.Keys[(fresh[i].Key, fresh[i].Durability)] = (fresh[i].Exists, fresh[i].Revision);
    }

    /// <summary>
    /// Whether the committed head of every key in <paramref name="held"/> is still what the transaction read. A key
    /// with a transient answer is asked again a few times, without the keys that answered; an answer that never comes
    /// counts as a change. The first change ends the refresh: no further check starts.
    /// </summary>
    private async ValueTask<bool> AllHold(List<HeldKey> held, CancellationToken cancellationToken)
    {
        List<HeldKey> pending = held;

        for (int attempt = 0; attempt < MaxCheckAttempts; attempt++)
        {
            if (attempt > 0)
                await clock.Delay(1 << (attempt - 1), cancellationToken).ConfigureAwait(false);

            List<List<HeldKey>> checks = GroupByProbe(pending);
            List<HeldKey>? unanswered = null;

            for (int first = 0; first < checks.Count; first += MaxConcurrentChecks)
            {
                Task<CheckOutcome>[] running = new Task<CheckOutcome>[Math.Min(MaxConcurrentChecks, checks.Count - first)];

                for (int i = 0; i < running.Length; i++)
                {
                    List<HeldKey> check = checks[first + i];

                    if (attempt == 0)
                        RefreshedKeys.Add(check.Count);

                    running[i] = Check(check, cancellationToken);
                }

                foreach (CheckOutcome outcome in await Task.WhenAll(running).ConfigureAwait(false))
                {
                    if (outcome.Changed)
                        return false;

                    if (outcome.Unanswered is null)
                        continue;

                    if (unanswered is null)
                        unanswered = outcome.Unanswered;
                    else
                        unanswered.AddRange(outcome.Unanswered);
                }
            }

            if (unanswered is null)
                return true;

            pending = unanswered;
        }

        return false;
    }

    /// <summary>
    /// Splits the keys into checks: each holds keys that one probe can carry, at most <see cref="maxProbeKeys"/>.
    /// </summary>
    private List<List<HeldKey>> GroupByProbe(List<HeldKey> keys)
    {
        if (keys.Count == 1)
            return [keys];

        List<List<HeldKey>> checks = [];
        Dictionary<HeldKey, List<HeldKey>> open = new(SameProbeComparer.Instance);

        foreach (HeldKey key in keys)
        {
            if (open.TryGetValue(key, out List<HeldKey>? check) && check.Count < maxProbeKeys)
            {
                check.Add(key);
                continue;
            }

            check = [key];
            checks.Add(check);
            open[key] = check;
        }

        return checks;
    }

    /// <summary>What one check found: whether a key changed, and the keys that gave no answer.</summary>
    private readonly record struct CheckOutcome(bool Changed, List<HeldKey>? Unanswered);

    /// <summary>
    /// Reads the committed heads of the keys of one check once and compares them with what the transaction read. One
    /// key is read as a single read, which a leader on this node usually answers on the calling thread.
    /// </summary>
    private async Task<CheckOutcome> Check(List<HeldKey> keys, CancellationToken cancellationToken)
    {
        if (keys.Count == 1)
        {
            (KeyValueResponseType type, long revision) =
                await readHead(keys[0].Key, keys[0].Durability, cancellationToken).ConfigureAwait(false);

            return Holds(keys[0], type, revision) switch
            {
                true => default,
                false => new(true, null),
                null => new(false, keys)
            };
        }

        string[] names = new string[keys.Count];

        for (int i = 0; i < names.Length; i++)
            names[i] = keys[i].Key;

        KeyValueProbeResult[] answers = await readHeads(names, keys[0].Durability, cancellationToken).ConfigureAwait(false);
        List<HeldKey>? unanswered = null;

        for (int i = 0; i < names.Length; i++)
        {
            switch (Holds(keys[i], answers[i].Type, answers[i].Entry?.Revision ?? -1))
            {
                case false:
                    return new(true, null);

                case null:
                    (unanswered ??= []).Add(keys[i]);
                    break;
            }
        }

        return new(false, unanswered);
    }

    /// <summary>
    /// Whether an answer shows the head the transaction read: true when it does, false when the key changed or its
    /// state cannot be known, null when the key must be asked again.
    /// </summary>
    private static bool? Holds(HeldKey held, KeyValueResponseType type, long revision) => type switch
    {
        KeyValueResponseType.Get => held.Exists && revision == held.Revision,
        KeyValueResponseType.DoesNotExist => !held.Exists,
        KeyValueResponseType.MustRetry or KeyValueResponseType.WaitingForReplication => null,
        _ => false
    };

    private void Sweep()
    {
        long now = clock.GetTimestamp();

        foreach (KeyValuePair<HLCTimestamp, State> pair in states)
        {
            if (clock.GetElapsedTime(pair.Value.TouchedTicks, now) > StaleAfter && states.TryRemove(pair.Key, out State? stale))
                stale.Dispose();
        }
    }
}
