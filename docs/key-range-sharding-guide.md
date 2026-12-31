# Key-range sharding guide

> **Audience:** developers who will maintain or extend Kahuna's key-range sharding system.
> It assumes you know what Kahuna is (a distributed key-value / lock / sequence store built on
> the Kommander Raft library) and no prior knowledge of how ranges, splits, or descriptors work.

---

## 1. Motivation

### The starting point

Kahuna stores every key-value pair inside a **partition**. A partition is one Raft group —
a small cluster of replicas that agree, via consensus, on an ordered log of writes. Each
partition has a leader; writes go through the leader and replicate to followers.

Originally, a key was assigned to a partition by **hashing** it:

```
partition = hash(key) % numberOfPartitions
```

Hashing spreads keys evenly, which balances load. It also destroys **locality**:
two keys that look adjacent to a human — `users/0001` and `users/0002` — hash to unrelated
numbers and land on different partitions. There is no way to say "all the `users/*` keys live
together."

### Locality

Without locality, two features are impossible:

1. **Ordered range scans.** A query like "give me every key between `users/0001` and
   `users/0500` in order" has to touch *every* partition, because the keys are scattered. You
   can't serve it from one place.

2. **Range-scoped locking.** A transaction may lock a slice of keys to read them
   consistently. Under hashing, a "lock everything starting with `users/`" lock has to
   block the *entire* key space on its partition — because that partition holds an arbitrary
   random subset of *all* prefixes, there's no clean boundary. One transaction locking a table
   stalls every other transaction touching that partition.

**Google Spanner** and **CockroachDB** address the same limits with **key-range sharding**.

### Contiguous key ranges

Instead of `hash(key)`, split the key space into **contiguous ranges**, ordered by the raw key:

```
Range A:  [ -∞   , users/0250 )   →  partition 5
Range B:  [users/0250, users/0700 )  →  partition 6
Range C:  [users/0700,  +∞   )   →  partition 7
```

Now `users/0001` … `users/0249` all live on partition 5, in order. A range scan touches only
the ranges it overlaps. A lock on `[users/0100, users/0200)` contends only with other
operations in that one slice — disjoint ranges never block each other.

The cost is that you give up automatic load spreading: if everyone writes sequentially to the
top of the key space (`users/0998`, `users/0999`, `users/1000`…), they all hit the *same*
range until it grows large enough to **split**. That's the tradeoff Spanner/CRDB accept, and
the system handles it by splitting hot/large ranges automatically.

### Routing modes

Kahuna did not throw away hashing. Routing mode is a **per-key-space property**:

- **Hash mode** (the default) — keys spread across partitions, no locality. Good for caches,
  system data, anything that only needs throughput.
- **Key-range mode** (opt-in per prefix) — contiguous keys co-locate, enabling ordered scans
  and range locks.

A "key space" is a key prefix (everything before the last `/`). Each key space is
unambiguously one mode or the other.

A key space can also name a **placement group**: everything before the first `|` in the key
space (`orders|rows` and `orders|idx:pk` both belong to group `orders`; a key space with no `|`
is its own group). Hash routing places the *group*, so key spaces that share a group land on the
same partition. See §4, "Placement groups".

---

## 2. The core data structure: range descriptors

Everything starts with the **range descriptor** — the record that says "this slice of keys
lives on that partition."

```csharp
RangeDescriptor {
    string  KeySpace;      // the prefix this range belongs to, e.g. "users"
    string? StartKey;      // inclusive lower bound (null = -infinity within the key space)
    string? EndKey;        // exclusive upper bound (null = +infinity within the key space)
    int     PartitionId;   // the Raft group serving [StartKey, EndKey)
    long    Generation;    // version counter, bumped on every split/merge (the "fence")
}
```

Files: `Kahuna.Core/KeyValues/Ranges/RangeDescriptor.cs`, `RangeMap.cs`.

The rest of the system depends on these rules:

- **Half-open intervals.** `StartKey` is *included*, `EndKey` is *excluded*: `[StartKey, EndKey)`.
  This is what makes adjacent ranges tile perfectly with no gap and no overlap. The end of one
  range is exactly the start of the next.

- **Ordinal comparison, always.** Every key comparison uses `StringComparison.Ordinal` /
  `string.CompareOrdinal` — never culture-aware. Culture-aware sorting
  would put `"r/9"` *before* `"r/10"` in some locales, silently corrupting the ordering the
  whole system depends on. If you add a new comparison path anywhere near ranges, it must be
  ordinal.

- **The two invariants** (call them "no gap / no overlap"): at every instant, every key in a
  key space is owned by **exactly one** range. `RangeMap.Validate()` checks this, and the test
  suite asserts it constantly.

### The RangeMap

`RangeMap` is the in-memory collection of descriptors for a key space, kept sorted by
`StartKey`. The key operations:

- `Find(keySpace, key)` — binary search for the single descriptor whose `[StartKey, EndKey)`
  contains `key`. This is the routing lookup.
- `FindIntersecting(...)` — all descriptors that own a key of a query (used by range scans, range
  locks, range probes and watches). The caller says if the end of the query is inclusive. An
  inclusive end can be the first key of a range, and then that range is in the result. A split
  always makes such a key, because it cuts at a key that exists.
- `Validate()` — asserts no-gap/no-overlap.

```
Find("users", "users/0300"):

  [-∞, users/0250)  [users/0250, users/0700)  [users/0700, +∞)
                          ^^^^^^^^^^^^^^^^
                          users/0300 lands here  → partition 6
```

---

## 3. Descriptor storage: the meta partition

The descriptor map is the source of truth for routing. If it's wrong or inconsistent, keys go
to the wrong place. So it must itself be **consistent and replicated** — exactly the guarantee
a Raft group gives.

Kahuna stores all descriptors on the **meta partition**: **partition 0**, the Kommander system
partition, shared with the partition-map coordinator.

```
Partition 0  →  the SYSTEM + META partition. Hosts Kommander's partition-map coordinator AND
                Kahuna's replicated RangeMap, distinguished by log type (see below). Never
                holds key-range data. Not in the hash pool.

Partition 1+ →  DATA partitions. Every user partition from 1 upward carries hash data;
                key-range data also lives here (≥ partition 1). Splits allocate fresh higher ids.
```

Partition 0 used to be off-limits: Kommander reserved P0 for its own coordinator and
routed *every* committed P0 entry there, never to Kahuna's `OnLogRestored` /
`OnReplicationReceived` callbacks. As of **Kommander 0.11.0**, P0 dispatches committed entries
**by log type**: the coordinator's own `_RaftSystem` entries go to the coordinator, and any
other log type is routed to the consumer (Kahuna) callbacks. That lets the descriptor map live
on P0 alongside the coordinator.

This simplifies coordination. Creating and removing the data partitions a split/merge
needs (`CreatePartitionAsync` / `RemovePartitionAsync`) requires the **P0 leader**, and the
descriptor-map cutover requires the **meta-partition leader**. With the map on P0 those are the
**same** leader — so a split/merge orchestrator only has to lead one partition (P0). Before the
move, the map lived on a separate partition 1, and an orchestrator had to lead both P0 *and* P1
at once — a colocation that isn't guaranteed in a multi-partition cluster (see §8).

### RangeMapStore — the single writer

`RangeMapStore.cs` owns the descriptor map. Its rules:

- **One writer.** All descriptor mutations funnel through `MutateAsync`, which only commits via
  a replicated P0 log entry, and only on the P0 leader. Serializing every change on one Raft log
  is what makes the no-gap/no-overlap invariant easy to hold — there is never a torn or racing
  update.

- **A dedicated log type.** Descriptor entries use `ReplicationTypes.RangeMap`, distinct from
  the normal `ReplicationTypes.KeyValues` and from the coordinator's `_RaftSystem`. This is what
  lets the map coexist on P0 with the coordinator: when a committed P0 entry has the `RangeMap`
  type, it rebuilds the in-memory map instead of going through the KV path or the coordinator.

- **Durable checkpoint.** The descriptor map's only
  durable home is P0's write-ahead log. But Kommander **compacts** (trims) committed log entries
  older than the last checkpoint — and a checkpoint marker carries *no state snapshot*. So
  naively checkpointing P0 would delete the very entries that hold the map, and a restart would
  rebuild an **empty map** → silent data loss. (The coordinator keeps its own state durable
  independently, so the consumer checkpoint is safe for *its* entries — but only because of the
  snapshot discipline below.)

  The fix: before every checkpoint, `RangeMapStore` writes a full snapshot of the map to a file
  (`{StoragePath}/rangemap_{revision}.snapshot`, atomic temp-write + rename). On startup it
  loads this snapshot *first*, then replays whatever WAL tail survived. Because every entry is a
  full idempotent snapshot, replay order doesn't matter. Only then is it safe to fire the
  checkpoint and let Kommander compact.

  **If you touch `RangeMapStore` persistence, preserve this ordering: snapshot to disk → then
  checkpoint. Reversing it loses the map.**

---

## 4. Routing: turning a key into a partition

```
                         ┌─────────────────────────────────────────┐
   key  ─────────────►   │  RangeRouting.Locate(registry, map,     │
                         │                 dataPartitionRouter, key)│
                         └───────────────┬─────────────────────────┘
                                         │
                  ┌──────────────────────┴───────────────────────┐
                  │  KeySpaceRegistry: what mode is this space?   │
                  └──────────────────────┬───────────────────────┘
                                         │
             ┌───────────── Hash ────────┴──────── KeyRange ──────────────┐
             ▼                                                            ▼
   DataPartitionRouter.Locate(key)                          RangeMap.Find(keySpace, key)
   hash over user partitions [1, N]                         → (PartitionId, Generation)
   → PartitionId, Generation = 0                            generation is the FENCE
```

All routing funnels through one static method, `RangeRouting.Locate(...)`
(`Ranges/RangeRouting.cs`). This single funnel is deliberate: it guarantees the two places
that route a key (see below) can never drift apart and disagree.

### KeySpaceRegistry

`KeySpaceRegistry.cs` answers "what routing mode is this key space?" It extracts the key space
as the prefix before the last `/` (matching how Kommander computes its hash boundary), and
returns `Hash` or `KeyRange`. Default is `Hash`. A space registered as `KeyRange` resolves via
the descriptor map; everything else hashes.

The registry is the routing-mode projection of the installed range map, and `RangeMapStore`
keeps it: every map the store installs (a committed entry, the leader's own entry, the durable
snapshot at startup, a P0 state transfer) reconciles the registry to that map's key spaces under
the store's install lock, **before** the map is published. A route captures the map first and
reads the mode second, so a reader that sees a space's descriptor in the map always sees the space
in `KeyRange` mode; reconciled after the swap, it would hash-route a key of a freshly seeded space
to a partition the rest of the cluster does not use for it. The reverse window (mode flipped, the
reader's map captured before the swap) leaves the reader with no covering descriptor. The locator
and the leader-side direct-write resolver then read the map again under the store's install lock
(`RangeMapStore.CurrentUnderInstallLock`), where the install that flipped the mode has published
its map, so a writer that races a registration never meets that window.

### DataPartitionRouter (the hash path)

`DataPartitionRouter.cs` is Kahuna's *own* hash assignment. Kahuna owns this — it no
longer delegates to Kommander's `GetPartitionKey`. It hashes a key over the user-partition pool
`[1, N]` through `HashPlacement.BucketOfKey` (`Kahuna.Shared/Routing/HashPlacement.cs`):
the key's key space, reduced to its placement group, digested with Kommander's jump-consistent
`HashUtils.ConsistentHash`. P0 hosts the meta map + coordinator and is **not** in the pool; every
user partition from 1 upward carries hash data. Hash-mode descriptors return `Generation = 0` (no
fence; hash spaces never split).

**Where `N` comes from.** The pool is the set of user partitions Kommander created at the
cluster's first boot. Kommander writes `InitialPartitions` into the committed partition map at
that first boot and ignores the setting at every later boot, so the router reads the pool from
the committed map (its hash-range entries) once the node has applied one, and from the setting
only before that. Partitions a key-range split creates are `Unrouted` and never join the pool.
Changing `InitialPartitions` on an existing deployment therefore changes nothing: the node logs
a warning at startup that names the committed and the configured values, and keeps routing over
the committed pool. (Routing over the configured value instead sent most placement groups to
partitions that did not exist, which made their rows unreadable.)

### Placement groups (co-locating hash key spaces)

Hash routing spreads *key spaces*, not keys: every key in `t:r` lands on one partition, and every
key in `t:i:pk` lands on one partition — but an unrelated one, because the two key spaces hash
independently. A consumer that stores a table's rows in one key space and its index entries in
another therefore gets them on the same partition only by chance (one chance in the pool
size). That chance decides, per table, whether a primary-key update is a
single-partition transaction: the one-phase commit path admits a read-only dependency only when it
sits on the anchor partition, so a table whose index landed elsewhere pays two barriers on every
commit and reports `off_partition_read` on `kahuna.durable_tx.one_phase_gate`.

The placement group closes that gap without a registry. The group of a key space is the prefix
before its first `|`; the hash runs over the group instead of the whole key space:

| key | key space (buckets, scans, descriptors) | placement group (hashed) |
|---|---|---|
| `t:r/0001` | `t:r` | `t:r` |
| `t:r\|i:pk/abc` | `t:r\|i:pk` | `t:r` |
| `orders\|rows/7` | `orders\|rows` | `orders` |
| `mydb/meta/orders` | `mydb/meta` | `mydb/meta` |

So `t:r/…` and `t:r|i:pk/…` always share a partition, while `t:r|i:pk` stays a key space of its
own for bucket scans, prefix locks and range descriptors. The rule is a pure function of the key,
so every node and every client computes it identically with nothing to replicate. A key space
with no `|` places exactly as it did before the rule existed, so existing data does not move.

Three consequences to keep in mind:

* **Renaming moves data.** Adding or changing a group on a key space that already holds data is a
  placement change; the old keys stay where they were hashed. Introduce a group when a key space is
  created, not after.
* **Key-range spaces start where hash routing places them.** `RegisterKeyRangeAsync` seeds a new
  space's whole-space descriptor through `KeyRangeSeedPlacement`. A space whose placement group has
  no descriptor yet seeds on the partition `DataPartitionRouter.HashPartitionOfKeySpace` gives the
  group, the one function hash routing also answers with, so a table's initial partition is the
  same in both routing modes and a group flipped to key-range routing lands where its hash-routed
  rows already are. A space whose group is already seeded (a table's index space registered after
  its rows) follows the group instead of the hash bucket: the anchor is the sibling space named
  exactly like the group when one is seeded, otherwise the lowest sibling by ordinal name, and the
  partition is that of the anchor's head descriptor (`StartKey = null`). The anchor is read from
  the map the seed entry extends, under the mutate gate, so two spaces of one group registered
  concurrently, or under different meta leaders, still start together. Existing descriptors never
  change and no data moves. After the seed, only a split or a manual range move changes where a
  range lives; the leader balancer moves partition *leadership* between nodes and never moves a
  range between partitions. The space flips to key-range routing on each node inside the install
  of the map that carries its descriptor, before that map is visible there, so a writer racing
  the registration is routed by hash until the descriptor is visible, never meets a key-range
  space with no descriptor, and never hash-routes a key whose descriptor it can already see.
  Should the first state ever be observed (a space registered with the mode-only
  `RegisterKeyRange` and no descriptor installed for it), the lookup refuses with
  `RangeDescriptorMissingException`, a `KahunaServerException` carrying `MustRetry` that every
  public surface answers as a retryable refusal. A route whose map was captured an instant before
  the swap is not that state: it reads the map again under the install lock and routes by range.
* **Clients see the rule.** The routing metadata (`GET /v1/cluster/routing`) publishes the hash
  identifier `kahuna.placement-group-jump-xxh32-v1` together with `prefixSeparator` (`/`) and
  `groupSeparator` (`|`); a client that does not implement exactly that stays on learned routes
  rather than mis-hashing the keys that carry a group.

### The two routing call sites

There are **two** independent places that derive a partition from a key. Both must agree, or a
split will misroute:

1. **`KeyValueLocator`** — routes a request to the right **leader node** (where do I send this
   operation?).
2. **The leader-side direct-write resolver** (`BaseHandler.ResolveDirectWritePartition`) — once on the
   leader, re-derives and fences the partition to **replicate into** (which Raft log do I append to?).

If only one of these consulted the descriptor map and the other still hashed, a write could be
routed to the correct leader but replicated into the wrong (stale) partition's log. That's why
both go through `RangeRouting.Locate`, and why the local consistent-hash **worker actor**
router (`KeyValuesManager.cs`, `ConsistentHashActor<KeyValueActor,…>`) is explicitly **out of
scope** — that one only shards work across local in-process actors for concurrency and has
nothing to do with which partition owns the data. Don't confuse the two.

---

## 5. The generation fence: making splits safe for clients

When a range moves (split or merge), any request that was routed using the *old* map must not
silently apply to the wrong place. The **generation** field catches that.

```
Client routes a write to key K:
    map says K → partition 6, generation 42
    client sends the write to partition 6, STAMPED with generation 42

Meanwhile, a split happens. The descriptor for K is now generation 43 on partition 7.

Partition 6 receives the write stamped generation 42:
    "My current descriptor is generation 43 (or I don't own K anymore)."
    → REJECT with MustRetry

Client sees MustRetry:
    re-resolves LocateRange → K now → partition 7, generation 43
    retries → lands on partition 7 → applied exactly once.
```

The fence is checked on the leader, just before replicating a key-range write, by
`RangeRouting.TryFenceKeyRange`. The proposal actor re-resolves the *current* descriptor and
rejects with `MustRetry` if there's no covering descriptor or the routed generation no longer
matches.

This fence is a **Kahuna-level** mechanism built on the
descriptor map's `Generation` field. It is **not** Kommander's `expectedGeneration` parameter.
Kommander does have a partition-generation concept, but it has no API to bump it at a key-range
cutover (it only bumps it inside its own hash-split/merge coordinator). So Kahuna runs its own
fence entirely. Don't try to wire the descriptor generation into Kommander's `ReplicateLogs`
generation — they are decoupled on purpose.

The routed generation threads through the request → proposal pipeline. On a fenced rejection,
the handler resolves the client's promise as `MustRetry` (via a `FenceRetry` flag) and the
client re-resolves and retries. The batch (`TrySetMany`) path threads a per-item
`RoutedGeneration` the same way — the single-key path had it first, and the batch path threads it
too so a batched multi-key set during a split can't slip through unfenced.

---

## 6. The split lifecycle

Splitting range `R = [S, E)` on partition `P` at split key `K` (where `S < K < E`) into
`[S, K) @ P` and `[K, E) @ P'`. Driven by `RangeSplitter.cs`.

```
   BEFORE:        [ S ─────────────── E )  @ P
                         split at K

   AFTER:         [ S ──── K )  @ P      [ K ──── E )  @ P'
                  (old gen)               (new partition, new gen)
```

Step by step:

1. **Choose K.** Size-based (range exceeds a target key count) or load-based. The trigger reads
   the whole range and keeps an evenly spaced sample of at most 4,096 of its keys, so K is a
   percentile of the whole range — for an even split, the median key of the range. There's a special case for
   **monotonic-append** workloads (sequential inserts at the top, like time-ordered IDs): split
   the **hot tail** rather than the median, because the median split would immediately need to
   split again. A `min-range-size` guard prevents splitting into a tiny/empty half (avoids
   thrashing). See `RangeSplitPolicy.cs`.

2. **Create the target partition P'.** This needs `IRaft.CreatePartitionAsync`, which requires
   the caller to be the **system-partition (0) leader**. The cutover (step 6) requires the
   **meta-partition leader** — and since the map lives on P0, that's the *same* leader. So one
   node leading P0 can do both. `SplitAsync` still takes a **pre-created** `newPartitionId` (the
   caller creates P' first, then calls `SplitAsync`), but both steps now route through the single
   P0 leader. The test helper `SplitViaLeaders` resolves that one leader and drives both steps
   through it.

3. **Transfer the data** for `[K, E)` from P to P'. Done in two passes. Each pass makes two reads of the
   range on P's leader, and it replicates the rows onto the Raft log of P' through the leader of P':
   - the **copy** (`RangeStateTransferService.CopyRangeToPartitionAsync`) reads the live rows at an MVCC
     snapshot timestamp, in pages of 256 rows;
   - the **walk** (`CarryHeldHistoryAsync`, step 4) reads what a snapshot does not show: the deleted keys,
     the expired keys, and the revisions that snapshot holds read.

   The first pass runs while the range accepts writes. The second pass runs under the quiesce lock and
   captures the writes in between. A replica keeps the newest revision of each row, so the order in which
   the rows of the two passes arrive changes nothing. A page is a `RangeSnapshotPage` with an FNV-1a
   checksum that the leader of P' verifies before it proposes the rows.

   **The rows go through the log of P' at every replication factor**, full replication included. Under
   full replication every node also hosts P, but a node can be behind on P's log. The election of P'
   compares the log of P' only, so such a node can win it. It then holds every committed write of
   `[K, E)`, because the writes are in the log that it leads. For the same reason the split reads the
   transaction state of the range from P's leader, and not from the stores of the node that runs the
   split. When that node applies the rest of P's log later, the entries of the moved keys have revisions
   at or below the copied ones, and P' continues from the copied revisions. A late entry of P therefore
   never replaces a row that P' wrote.

   **The second pass writes only the rows that changed.** The first pass records a 128-bit hash of each row
   that it wrote (`CopiedRows`, 16 bytes for each row, in the memory of the node that runs the split). The
   second pass reads the whole range again and leaves out each row with a recorded hash. The hash covers the
   key, the value, the revision, the state, the expiry and the commit time. The commit time alone is not
   enough, because a deferred settlement can apply a write after the first pass with a commit time before
   it. The changed rows of many pages go into one proposal. So the time that the range refuses writes is
   the time of the two reads plus the entries of what changed. The reads still grow with the number of
   keys, deleted keys included, but one read costs much less than one entry in the log of P'. The Warning
   line of the cutover shows how many rows each pass wrote.

   **The copy hold.** A row that the second pass leaves out must still be on every replica of P'. Until the
   cutover the map gives the row to P, so a node that hosts P' could remove it: a node that stops hosting P
   purges the rows of P, and a snapshot install of P starts with the same purge. So the split commits a copy
   hold in the range map before it copies the first row (`RangeMapStore.HoldRangeForCopyAsync`). The hold is
   a `QuiesceOwner` with no `QuiescedUntil`. No write fence reads it, so the range stays open. Both purges
   keep the rows that it covers (`RangeMoveHolds`). The quiesce takes the place of the hold in one map entry,
   and only while the map still shows the hold. Otherwise the attempt fails with `QuiesceFailed`. The split
   releases its hold when it fails, and the P0 leader releases the hold of a process that is gone.

   An install of P on a node that hosts a split-created partition with no range confirms its map against the
   meta partition before it removes a page of rows. If it cannot confirm the map, the install fails before it
   removes the page, and the sender tries again.

4. **Quiesce** the range during the catch-up→cutover window so no write is lost. Two
   complementary layers:
   - The **WriteFence range lock** on `[K, E)`. It coexists with Shared readers and plants
     no per-key write intents. It is installed by a message on the source
     partition leader's key-value actor, which is the same single-threaded mailbox every write for
     that key space passes through — so it is exactly ordered against writes already in flight: one
     admitted before the lock is already proposed, one admitted after is refused. It blocks 2PC
     commits and direct sets, deletes and extends alike.
   - The **descriptor quiesce**: `RangeDescriptor.QuiescedUntil` / `QuiesceOwner` /
     `QuiesceStartKey` / `QuiesceEndKey`, published by `RangeMapStore.QuiesceRangeAsync` right
     after the lock is taken. Because it rides the replicated map it is enforced on **every** node,
     and — unlike the lock, which is in-memory and leader-local — it survives a leadership change
     on the source partition: a newly promoted leader holds no lock but still refuses writes into
     a range whose contents are being copied elsewhere.

   It is checked in two places for a **direct write**. `KeyValueLocator` bounces a set pre-route,
   which keeps a doomed write off the wire; `RangeRouting.ResolveForDirectWrite` refuses it on the
   partition leader at admission, which is the binding one — every direct persistent write passes
   through it just before proposing, whichever node the client happened to talk to.
   `DirectWriteRouting` reports *which* guard refused (`Quiesced` vs `GenerationFenced`), because
   the two cover opposite sides of the cutover and conflating them hides which fired.

   A **transactional commit** (the durable-intent path) is checked in two places of its own, with
   the same division of labour. The coordinator refuses the commit before anything is prepared when
   a written key, or the record anchor, lies in the quiesced part of a range on its node's map:
   `MustRetry` with the refusal class `RangeQuiesced`, nothing durable, the same handle retried once
   the window ends. The binding check is the partition write scheduler's dispatch fence
   (`RangeMapWriteFence.IsQuiesced`): a prepare, re-prepare, one-phase bundle or record
   initialization is released retryably on the partition leader, against the leader's own map, just
   before it would be appended — so it holds for a coordinator whose map had not applied the quiesce
   yet, and on a source leader promoted mid-move that holds no range lock. Decisions, settlement and
   materialization are never refused by a quiesce: the move waits for the range's undecided intents
   to decide and settle before it copies, so refusing them would stall the move against the very
   transactions it waits for. Every key-range key a transaction writes carries its own dispatch fence
   (`DurableFinalizeInputBuilder`), because a split quiesces one half of a descriptor and a group can
   hold keys on both sides of the split point: a commit confined to the staying half goes through
   during the window. Releases are counted under `kahuna.kv.write.rejections{reason="range_quiesced"}`
   and coordinator refusals under `kahuna.durable_tx.range_quiesce_refusals`.

   A quiesce can also arrive **while a commit is in progress**, after the coordinator's check and
   before the commit is decided. The commit probe has then claimed the staged intents, and a snapshot
   read waits for a claimed intent, because its transaction can commit at a timestamp that the read
   must see. The catch-up copy is a snapshot read, so the move waits for the commit, and the commit
   cannot prepare until the move ends. The coordinator ends such a commit: it aborts the transaction
   through its record (`TransactionCoordinator.ConcludeCaughtByRangeMove`), which releases the intents,
   and the copy continues. An interactive session answers `Aborted` with the refusal class
   `RangeQuiesced`, and a script answers `MustRetry` with the same class. A commit whose decision
   applied first is reported as `Committed`. If the coordinator's map does not show the quiesce yet,
   the first call answers `MustRetry` and the next call ends the commit. Each conclusion is counted
   under `kahuna.durable_tx.commits_caught_by_range_move{outcome}` and logs one Warning line. A first
   commit call that arrives inside the window is not affected: its intents are not claimed, the copy
   reads past them, and the same handle can commit after the window.

   A copy that still waits at its limit (5 s for each page inside the quiesce) gives up with
   `TransferFailed`. Its log line names the rule, the key and the transaction it waited for, for example
   `ClaimedIntent on key 'users/0300' held by transaction HLC(…)`. The leader that refused the page
   supplies the name, so the line is complete when another node runs the move. See
   [pages that wait](keyvalue-caching-and-eviction-guide.md#scan-pages-that-wait).

   The dispatch fence reads the map of the node that dispatches, and the quiesce reaches that node
   a replication round after the node that runs the move commits it. So before the move settles or
   copies anything, it asks the **source partition's leader to confirm the quiesce**
   (`RangeStateTransferService.ConfirmRangeQuiesceOnPartitionLeaderAsync`, a unary inter-node call).
   The leader answers yes only when all three hold, in this order:

   1. A quorum confirms that it leads the source partition, so it is the node whose write scheduler
      dispatches the partition's proposals.
   2. Its own applied map shows this move's quiesce over the whole interval. A leader whose map does
      not show it yet runs a confirmed read of the meta partition, which applies everything committed
      before the question, instead of waiting for the entry to arrive on its own.
   3. Every write its scheduler had already dispatched for the partition is applied. The leader
      proposes one empty progress entry through the same scheduler and waits for its own ordered
      apply to pass it.

   Without the second, a one-phase commit whose validation ran before the range lock existed is
   appended on the source after the move gathered the range's state, and is acknowledged there.
   Without the third, a proposal that passed the fence a moment earlier reaches the stores after
   the settle barrier looked. The move asks again until the leader confirms; no confirmation within
   5 s refuses the attempt (`QuiesceFailed`, which the trigger retries) and is counted under
   `kahuna.range.move.unconfirmed_quiesce_refusals`. A leader of an older version does not know the
   call, and the move then goes on as it did before, with a warning. The confirmation is valid for one
   term of the source partition only. A leader of a later term can have a map without the quiesce, so it
   can accept a write that no copy holds. The move therefore keeps the term and makes the seal (step 5)
   in the same term. A leader change between the two refuses the attempt.

   The quiesce carries a **deadline**, not a flag: a split executor that dies mid-window leaves a
   range that reopens on its own rather than one that refuses writes forever. The release is scoped
   to the split's own transaction id, so a straggling release cannot reopen a *later* split's
   window, and a successful cutover clears the quiesce atomically by replacing the descriptor.

   A move also carries what its copies cannot: each key's revision at each snapshot hold, every tombstone
   of the range and the last row of every expired key, all walked on the source leader. A split walks them
   ahead of the quiesce, with its first copy, and again inside the quiesce, where it writes the tombstones
   and expired rows that are new and the revisions of the holds registered since. A merge walks them inside
   the quiesce, because every merge write into the survivor's log must follow the stamp.
   A snapshot scan shows neither a deleted key nor an expired one. Without that walk such a
   key would come back to life at the cutover in two cases: the bulk copy carried an older row of it, or a
   replica of the destination is behind on the source's log and holds an older row. The moved range's
   descriptor records what it can answer, at every replication factor, so every
   replica refuses a read at any other timestamp below the move: see the
   [MVCC snapshot floor guide](mvcc-snapshot-floor-guide.md#reads-of-a-range-moved-by-a-split-or-merge).

   Once the deadline passes, the range lock and the descriptor quiesce admit
   writes into `[K,E)` again, on P, after the catch-up copy. A split that is still running at that
   point must not cut over, because every such write would become unreachable the moment the range
   routes to P'. So the in-window steps (the settle barrier, the catch-up copy, the lock transfer
   and the transaction-state hand-off) run against the quiesce's remaining time, and immediately
   before the cutover the split checks that the quiesce still holds with a margin for the cutover's
   own meta commit and for clock skew between the driver and the source leader (a fifteenth of the
   TTL, between 200 ms and 2 s). A split that outlived its quiesce answers `QuiesceExpired`
   (retryable; the trigger backs off as for a refused drain) and the range reopens as before. The
   TTL is `--range-move-quiesce-ttl` (default 30 s); a successful cutover logs one Warning line with
   the span, both partitions, the generation and the quiesce time left, so a run's timeline can be
   read back from a node log kept at that level. Merge has the same guard.

5. **Seal the source.** The cutover changes the owner of `[K, E)` on P0 only. A replica of P can be
   current on P's log and behind on P0. If it leads P after the cutover, its map still gives it
   `[K, E)`, and it would accept writes and answer reads of keys that P' owns. So the last step before
   the cutover puts the same fact into the log of P: an entry of type `rangeseal` with the key space, the
   interval, the generation that the cutover publishes, and the id of the move
   (`RangeStateTransferService.SealMovedRangeOnPartitionLeaderAsync`). The leader of P commits and applies
   the entry before the move goes on. A later leader of P applied the whole log of its predecessors
   before it serves, so it holds the seal.

   **Rule.** The leader of P refuses a key that a seal covers with `MustRetry`, unless its own map places
   the key on P with the generation of the seal or a higher one (`RangeSealGate`). It asks after it
   confirmed its leadership. The rule applies to every read, write, scan page, probe and lock, and to the
   dispatch of a prepare or a record. It does not apply to work that P accepted before the move: the
   release of a lock, the settlement of a decided transaction, and the apply of the log. Each refusal
   increments `kahuna.range.move.seal_refusals`. A range that a later merge gives back to P has a higher
   generation, so P serves it, and the old seal can stay.

   **Reads during the cutover.** From the seal until the leader of P applied the cutover, a read of
   `[K, E)` answers `MustRetry`. This is normally one replication round of P0. The half that stays on P is
   not affected.

   **A move that fails after the seal.** The seal has no deadline: with one, P could serve the range again
   while a cutover that it did not see yet is in force. `RangeMoveRecovery` ends what the move left:

   1. The leader of P0 releases the quiesce stamp of each move that does not run in its own process, and
      each stamp whose deadline passed. It does this when it takes the leadership, when its map gets such a
      stamp later, when a move of its own process could not remove its stamp, and once for each
      `--range-collection-interval`. A cutover requires the stamp of its move, so such a move can never
      cut over.
   2. The leader of P confirms that its map holds everything P0 committed. When the stamp is gone and the
      map still places the interval on P with a lower generation, it proposes the entry that lifts the
      seal. A refusal by the seal starts this work, and so does a new map or a leader change of P.

   Reads work again after the lift. When the node that ran the move stopped, a write into `[K, E)` also
   waits for the range lock of the move, which ends with `--range-move-quiesce-ttl`. A lift logs one
   Warning line and increments `kahuna.range.move.seals_lifted`.

   **Storage.** Each node keeps the seals of its partitions in memory and in one file
   (`{StoragePath}/rangeseals_{revision}.snapshot`), because P's log is compacted. A whole-partition
   snapshot carries the seals of its partition. When the file cannot be read, the node refuses every key
   on the partitions it leads until it confirmed its map with P0. A file that the node writes before that
   confirmation is marked as incomplete, so the rule also applies after a restart.

   **Failure and older versions.** A source leader that does not seal within 5 s, or that is in another
   term, refuses the attempt (`QuiesceFailed`), counted under
   `kahuna.range.move.unsealed_source_refusals`. A source leader of an older version cannot seal. The move
   then goes on with a warning, and P has no protection from a leader with an old map. A replica of an
   older version that becomes the leader of P ignores the seal. Upgrade all nodes before you rely on it.

6. **Atomic cutover.** One `MutateAsync` meta-transaction on P0: bump generations,
   write the two new descriptors (`[S,K)@P` and `[K,E)@P'`), remove the old one. The transaction changes
   nothing when the descriptor no longer carries the quiesce stamp of this move. Because
   `MutateAsync` is the single serialized writer, overlap is impossible. After commit, routing
   sends `[K, E)` traffic to P'. In-flight requests against P for `[K, E)` fail the generation
   fence and retry onto P'. The quiesce is released in the cutover `finally`.

The transaction-state handoff used by both split and merge gathers and replicates receipts, records,
intents and committed heads one page at a time before cutover. Replicated handoff chunks contain at
most 512 items; intent chunks also target at most 1 MiB of value bytes, allowing a single oversized
intent to progress. Gather pages keep all entries sharing one range key together, so the 512-item
gather target can be exceeded for that key. These are batching targets, not a guarantee that arbitrary
values fit transport limits. Any failed gather or handoff prevents cutover. Whole-partition replica
seeding is a separate path; see the [snapshot and Raft recovery guide](snapshot-and-raft-recovery-guide.md).
A whole-partition export of a move's destination waits until the cutover, because before it the map
gives the copied rows to the source and the export would leave them out.

**The committed heads travel with the range.** The staged-base fence (see the
[transaction lifecycle guide](transaction-lifecycle-guide.md)) judges a prepare against a committed-head
ledger that is sliced per partition: a slice holds the heads whose settlements applied through that
partition's log. The moving keys' heads therefore sit in the *source* partition's slice, and a
destination that started with an empty slice could only judge them from each node's own copy of the
source slice. That copy is not ordered with the destination's log: the destination's leader could hold
it behind its replicas (apply lag under a split cascade), or not hold it at all (a node that never
hosted the source, or purged it after a merge). A leader that admits a prepare its replicas refuse is
the shape that lets a stale-base commit be acknowledged. The handoff now gathers the moving range's
heads from the source leader (the per-key maximum across its slices, kind `CommittedHeads` of the range
transaction-state gather) and replicates them onto the destination's log as seed commands
(`PREPARED_INTENT_SEED_HEAD` in the prepared-intent delta). A seed is a monotonic head record in the
destination's slice — an older seed, a re-driven handoff and a replay fold as no-ops — and it lands
before cutover, so every prepare the destination later judges for a moved key is judged against state
every replica of the destination holds at the same log position. A source leader on a build without the
kind answers no heads, and the destination then judges as it did before the handoff existed.

**A moved leg lives in two logs, and a node may apply them out of order.** A transaction prepared on
the source before the cutover settles after it on the partition that owns the key by then, the
destination: the finalizer re-resolves the key at settlement time. A node that applies both logs in
real time sees the prepare before the settle. A node that applies them with a skew sees the settle
first: a restarted node that catches up the source and a destination created while it was down, or a
follower that lags on one partition. Two rules keep such a node on the same state as its peers. The
settle records the leg's settled identity even when it finds no intent, and a prepare is rejected as a
settled replay when its identity is remembered on *any* slice of the node, not only on the slice of the
log that carries it; without that the source's prepare re-installed the settled leg as a phantom holder,
every later one-phase bundle of the key failed its bundled-prepare gate on that node alone, and the node
served the key one revision behind its peers once it led. And the apply-time staged-base fence judges a
prepare against the slice of the log that carries it when that slice remembers the key, falling back to
the widest memory only when it does not; the destination's seeds reflect the cutover, a later point than
the source's older entries, and judging those entries against the seeds refused valid prepares and fired
vetoes that found their commits already recorded (`kahuna.durable_tx.stale_base_vetoes_late` with no
loss behind it).

**A prepare is refused only by an intent that the same log carried.** The intent store is one map for
the node, and each live intent has a carrier: the partition whose log delivered its prepare. A prepare of
a partition's log is refused as held by another transaction only when an intent with that carrier holds
the key, and a bundled commit's read dependency is refused by a foreign intent under the same condition.
The verdict on an entry of a log is then a function of that log. A move settles every intent of the
moving range on the source before the cutover, or hands it to the destination through the destination's
log, so a replica that applies the two logs as they were written never holds an intent of one log when
the other log prepares the key. A node that catches up both logs applies them in another order: the
source's prepare of a transaction that prepared, committed and settled before the cutover, then the
destination's bundle of the key's next transaction, and the source's settle after that. With the carrier
ignored, the replayed source intent refused the destination's prepare, the bundled commit gate refused
the bundle on that node alone, and the node stayed one revision behind on every key of the bundle. The
opposite order also differed from the peers: an intent of the destination refused the replayed source
prepare of the key, the gate refused the source bundle on that node alone, and the source slice of the
node never recorded the head of that transaction for the key.

A key can then hold two live intents on such a node, one for each log. The one with the later commit
timestamp is in the map, where reads, scans and the recovery sweep find it. The other is covered: it is
found by its transaction identity and by its log only. When the intent in the map settles first, the
covered intent takes its place, so the map always shows the latest live intent of the key. The settle of
a transaction finds its own intent in either place, and it records the committed head and the settled
identity in the slice of the log that delivered the settle, as on every other replica. A settle that
finds no intent of its transaction, and no intent that holds the key against its own log, is a settle of
an absent intent, and it records the settled identity. A committing settle records the settled identity
when another transaction of its own log holds the key too. An aborting settle does not: it follows a
prepare that the log refused over that holder, and the same attempt can be prepared again. An intent
that a move handed to the destination has its prepare in both logs and holds the key against both.
`kahuna.durable_tx.covered_intent_installs` counts the prepares that installed beside an intent of
another log. It is zero on a node that applies its logs in step.

A checkpoint writes a live intent with its carrier when the carrier is not the partition of the file
(`foreignCarriedIntents` of the prepared-intent snapshot), so a restart inside the catch-up keeps the
rule. A build that does not read the field does not load those intents. A whole-partition export carries
the intents that hold their key against the exported partition. An install replaces the intents of the
partition's keys that hold against the partition's log, and it keeps an intent of one of those keys that
another log carried: that intent is the state of the other log, and its settle arrives through that log.

An install also drops every intent that only the partition's log carried, whatever partition owns the
key now. A split settles the intents of its moving range through the source's log before the cutover. A
settle is committed on a majority of the source's replicas, so a replica that is behind can hold the
prepare and not the settle. If that replica then installs a snapshot of the source past the settle, the
snapshot holds no intent of the moved key, and the install does not replay the settle. A purge of a
partition that a node stops replicating drops the same intents, because the node applies no more of that
log. Each such drop on a purge increments `kahuna.durable_tx.unhosted_log_intent_drops` and logs one
Warning line. Both steps persist the prepared-intent slices of the partitions that own the dropped keys
before they report success, so a restart does not load the dropped intents again.

The rule depends on the settle barrier. An intent that is prepared on the source after the hand-off
gather and is not handed to the destination does not refuse the destination's prepares at apply. The
destination's leader still finds it as a foreign holder before it proposes a prepare of the key. A node
on a build without the rule refuses a prepare that a node with the rule admits only in the catch-up
order, where the older build already differs from its peers.

**A replayed prepare is not judged against its own outcome.** A head that only another slice remembers
is used when the slice of the prepare's own log holds nothing for the key. The apply-time fence does not
use such a head when the node routes the key to a partition other than the one whose log carries the
prepare: the prepare is then history of a key that left the partition, and the head is from a later
time. A node that cannot route the key keeps the head, which preserves the protection of a range that
moved before the hand-off carried heads. On such a node the fence still does not judge the prepare
against a head of another slice that has the prepare's own revision and commit timestamp. That head is
the transaction's own commit, which the node holds when it applied the destination's seed of the commit
before the source's prepare. A head of the prepare's own slice is always judged. Both cases are counted
by `kahuna.durable_tx.staged_base_fence_replayed_prepares` with the reason `own_commit` or
`foreign_slice`. Before, each one fired a veto that found the commit recorded and counted an
acknowledged write as lost.

### Node-global storage and orphan retention

- **The persistence backend is node-global, keyed by the full key string** — *not* physically
  partitioned. Shared local storage does not imply that a different node already has the data. Under
  **per-partition placement**, source and destination can have different replica sets. Under **full
  replication**, every node hosts both, but a node can be behind on the source's log. So the copy of the
  rows and the handoff of the transaction state go through the destination's log in both modes.

- Because of that, after cutover the source `P` does **not** delete `[K, E)` — it **orphan-
  retains** those rows. They become unreachable through routing (everything for `[K,E)` now
  resolves to P') but they're not deleted, because a real delete from the shared store would
  also remove P''s copy. Orphan retention is harmless-but-wasteful, and it's also what makes
  certain mid-scan-split cases read correctly (a stale descriptor query still finds the data).

Partition-scoped storage (see §11) would make physical cleanup independent of shared rows and routing.

---

## 7. Merge, scans, buckets, and range locks

With split in place, the rest of the system is about *using* and *maintaining* the ranges.

### Merge

`RangeMerger.cs` is the inverse of split: when two adjacent ranges `[A,B)@P1` and `[B,C)@P2` are
both under the minimum size, coalesce them. It bulk-exports `[B,C)` to the survivor P1, does an
atomic `MutateMapAsync` cutover replacing the two descriptors with one `[A,C)@P1` at a bumped
generation, and returns the retired partition id so the caller can `RemovePartitionAsync` it.
Before copying, merge acquires a `WriteFence` on `[B,C)`, publishes descriptor quiesce and asks P2's
leader to confirm it, exactly as a split does for its source; it settles decided intents and
transfers transaction state before cutover. Its last step before the cutover seals `[B,C)` in P2's log
(step 5 of the split), because P2 keeps running until its Raft group is removed. A failure prevents
cutover.
The same cutover entry lists P2 in the map's `RetiredPartitionIds`, so the pending removal is
part of the committed map rather than a memory of the node that merged. The generation fence
covers stale routing exactly as in split.

A merge moves `[B,C)` through P1's Raft log at every replication factor, full replication included.
It reads the pages and the transaction state from P2's leader, and it replicates every tombstone of
`[B,C)` with the rows. Under full replication every node also hosts P2, but a node can be behind on
P2's log when P2 retires. Once P2 is removed, no log gives that node the end of P2's log, so the
rows, the tombstones and the transaction state must reach it through P1's log. For the same reason
the merged range records the copy's timestamp as its history bound at every replication factor (see
the [MVCC snapshot floor guide](mvcc-snapshot-floor-guide.md#reads-of-a-range-moved-by-a-split-or-merge)).
The tombstone walk runs inside the quiesce, so a range with many delete records takes longer to
merge.

Once a node learns that P2 is retired, it drops each prepared intent that only P2's log delivered.
P2's log delivers no settle for such an intent on that node, and the transaction-state hand-off gave
its outcome to P1. The node also refuses a later prepare from P2's log, and skips such an intent when
it loads its snapshot files at start. A node learns of the retirement from the range map's
`RetiredPartitionIds`, or from Kommander's partition map once the group is removed. Each drop
increments `kahuna.durable_tx.retired_log_intent_drops` and logs one Warning line.

A retired partition id is **never reused**. Removing a partition leaves a tombstone in Kommander's
partition map — the id cannot be created again — so splits allocate from that map (one past every id
ever used) rather than from the descriptor set, which forgets an id as soon as its range is merged
away or its split is rolled back. Partition ids therefore climb monotonically, and gaps in them are
normal.

### Multi-range ordered scans (`LocateAndGetByRange`)

Once a key space is split, an ordered scan from `startKey` to `endKey` may cross several ranges. The
locator resolves the **ordered set of descriptors** the scan spans, pages within each, and
**stitches** results in key order. `ClipRange` cuts the scan to the keys that each range owns, so each
key is read from one partition only. When an inclusive `endKey` is the first key of a range, that
range serves it, and the part of the range below ends before it. The partition below can still hold
an old copy of that row.

The cursor (`KeyValueRangeCursor`) names the last key that the page consumed, and the next page starts
strictly after it. Each page looks up the ranges in the live map from that key, so a split or a merge
between two pages needs no special step.

The last consumed key can be a key that is not live. A part of a page stops at its limit or after a
number of deleted keys, and rows that a committed transaction deleted count until the delete is settled.
A page can therefore have no items and `HasMore` true. Code that reads a whole range must use `HasMore`
as the end condition and `KeyValueGetByRangeResult.GetResumeKey()` as the next start. A page with no
items is not the end of the range.

#### Snapshot of a scan

A scan of persistent keys with no `readTimestamp` shows one snapshot over all its pages. Every page reads at
the timestamp of the snapshot, the first page included, and the cursor carries it to the next page. How the
first page gets the timestamp depends on the number of ranges that the request covers:

| Ranges | Timestamp of the first page |
|---|---|
| One | The leader that serves the page takes it (`LocatorScanOperations.ServeRangePage`) |
| Several | The locator asks the leader of each range for a timestamp (`GetScanSnapshot`), takes the highest one, and reads every range at it |

Each leader confirms its leadership with a quorum, and takes a timestamp at or above every commit that
is applied on its ranges. The timestamp of the scan is therefore at or above every write that was
acknowledged before the scan. A commit timestamp comes from the clock of its coordinator, which can be ahead of the
clock of the leader. Each node keeps the highest such commit for each partition
(`PartitionHistoryBounds.HighestLeadingCommit`), and the timestamp is not below it. A range that a split or
a merge moves takes this value to its new partition before the new map is visible.

A first page has these properties:

- It waits for each transaction in its commit whose commit timestamp can be at or below the snapshot. The
  leader waits at the same timestamp for at most 1 second (`LocalScanOperations.ScanSnapshotWaitMs`), and
  then answers `MustRetry`. A commit that starts during the wait does not extend it.
- In a transaction, it shows the staged writes of the transaction and pins the rows that it serves. A row
  that changed after the snapshot gets no pin.
- It repairs an entry in memory that is older than the stored row of its key, and does not serve it. A page
  at a `readTimestamp` of the caller does not do this.
- A leader refuses a read more than 5 seconds ahead of its clock (`CommitAdmission.MaxClockLeadMs`). After
  a commit with a larger lead, the scans of its range answer `MustRetry` until the clock is near the commit.

A first page over several ranges also has these properties:

- It costs one more round trip. The locator asks all the leaders at the same time.
- It answers `MustRetry` when one of the ranges has no leader that confirms, also when the page ends
  before that range.
- The clock of a leader can be below the timestamp of the scan until a page reads one of its ranges. A write
  that starts during the scan on such a range can have a commit timestamp at or below the snapshot, and the
  scan then shows it. The scan still shows all the writes of a transaction or none of them.

A long scan can answer `SnapshotTooOld` when the history at its timestamp is no longer kept. Use a snapshot
hold for such a scan.

A scan of ephemeral keys does not have this guarantee. Its first page reads the current state. Over one range
the later pages read at the time of the first page, and the scan can show a part of a transaction. Over
several ranges each page reads the current state of each range. The same applies to persistent keys while a
leader runs a version that does not know `GetScanSnapshot`.

#### Page limits

The limit of a page has the same meaning for one range and for several ranges:

| Limit | Meaning |
|---|---|
| `0` | The page size of the server (`KeyValueScanLimits.MaxRangePageSize`) |
| `int.MaxValue` | No limit. Only a caller in the same process can ask for it; the endpoints reduce it to the page size of the server |
| Negative | Refused with `InvalidInput` |

### Multi-range bucket reads (`LocateAndGetByBucket`)

A "bucket" is a prefix scan (everything starting with `P`). Treat the prefix as the key
interval `[P, P⁺)` where `P⁺` is P's ordinal upper bound, then:

- Ask the map for **only** the descriptors that *intersect* `[P, P⁺)` — not a blind broadcast
  to all nodes, not all ranges.
- **Single-range fast path:** if the prefix lives in one range, short-circuit to the old
  single-leader path — no coordination cost when there's nothing to coordinate.
- Otherwise fan out **in parallel** (bounded by a `SemaphoreSlim(8)`), each partition clipping
  its scan to `[max(StartKey, P), min(EndKey, P⁺))`, and merge the key-sorted streams. Each range
  is read with range pages, and with no `readTimestamp` each page is read as the first page of a scan. The
  bucket has no common timestamp.

Hash-mode and `{db}/meta` buckets keep the simple single-leader path untouched — they don't
split, so there's nothing to union.

> Note: same-leader **coalescing** (grouping descriptors on one leader into a single RPC) is
> *not* implemented at the locator level — it fires one paged query per descriptor in parallel
> and leaves any same-leader batching to the gRPC transport layer. If same-leader fan-out ever
> shows up as a bottleneck, that's the place to optimize.

### Per-range locks

Per-range locks are the main reason key-range routing exists. `LocateAndTryAcquireExclusiveRangeLock`
fans out one sub-lock per intersecting descriptor's partition, with clamped bounds. The bounds follow the
same rule as a scan: a lock on `[A,B]`, where a range starts at `B`, has a sub-lock on the partition
of that range. A lock on `[A,B)` does **not** block a concurrent operation on the disjoint `[B,C)` —
they're on different partitions. Hash routing cannot provide this isolation.

Implementation details:

- **Deterministic acquire order.** Sub-locks are acquired in `StartKey` order so two
  overlapping range-lock requests can never deadlock by grabbing in opposite orders.
- **Rollback on partial failure.** If one sub-lock fails, the already-held ones are released
  (release failures are logged).
- **Acquire-time fence.** After all sub-locks are held, re-read `FindIntersecting`
  and compare to the pre-acquire snapshot via `DescriptorSetStable` (count + per-descriptor
  `(PartitionId, Generation)`). If a split landed in the acquire window, roll back everything
  and return `MustRetry`. *Known limitation:* this compares two reads of the **local** map, so
  it only catches splits this node has already observed; cross-node map skew is backstopped by
  the write-path fence and the split's quiesce lock, not fully closed here.
- **Wait on the server.** A `Shared` or `Exclusive` request on one key can wait on the leader of the key. A request over
  more than one key cannot. See
  [lock requests that wait for their key](transaction-read-and-lock-semantics-guide.md#lock-requests-that-wait-for-their-key).

> **Prefix locks are deprecated on ranged spaces.** The old whole-bucket prefix lock can't
> express a clean boundary once a space is split, so on a key-range space both acquire and
> release return the typed `KeyValueResponseType.PrefixLockUnsupportedOnRangedSpace` (105)
> rather than a generic error — pushing callers to migrate to the range lock deliberately. On
> hash spaces, prefix locks work as before.

---

## 8. Automatic split & merge triggers

Splits and merges don't have to be manual. Two background actors watch the ranges:

- **`RangeSplitCheckerActor` / `RangeSplitTrigger` / `RangeSplitPolicy`** — reads each range to
  its end (from the local replica, or from the range's partition leader when this node does not
  host the range), keeps an evenly spaced sample of at most 4,096 of its keys (`RangeKeySample`),
  and when a range crosses the size threshold, picks a split key from that sample (the median of
  the range, or its 75th percentile for monotonic-append) and drives the split. Each sample entry
  also carries the write counts of the keys between it and the next entry, so a write-centroid
  split counts every key of the range.
  A clamp guard prevents cascades and below-min splits.

- **`RangeMergeCheckerActor` / `RangeMergeTrigger` / `RangeMerger`** — finds adjacent under-min
  ranges and merges them. Every pass on the P0 leader first removes each partition the committed
  map lists as retired (`RemovePartitionAsync` is idempotent) and then commits a map without the
  id, so a removal that failed on the merging node — or a merging node that lost leadership or
  restarted before it — is finished by whichever node leads P0 next instead of orphaning a live
  Raft group. The store refuses to list a partition as retired while a descriptor still routes
  to it.

> **Operational note:** both auto-split and auto-merge run only on the **P0 leader** — the
> trigger guards itself with `AmILeader(P0)` and returns early otherwise. Creating/removing a
> partition needs the P0 leader and the cutover needs the meta-partition leader, and since the
> map lives on P0 those are the same node — so a single P0 leadership grant is enough. (Before
> the map moved to P0 this required one node to lead *both* P0 and the separate meta partition
> simultaneously, which isn't guaranteed in a multi-partition cluster; that colocation
> requirement is now gone.) The tests put P0 leadership on one node with
> `ForceLeaderForTestingAsync` so the trigger runs.

---

## 9. Administering ranges from outside the process

Everything above happens on its own. This section is about the surface that lets you *see* and
*steer* it on a running cluster: read the map, put a key space under key-range routing, force a
split, run a merge pass. Same operations the background triggers perform — an operator escape hatch
and a test hook, not a rebalancing feature.

Every call exists on REST, on gRPC, and in `kahuna-cli`, and all three reach the same code.

| What | REST | CLI |
|---|---|---|
| Read the map | `GET /v1/ranges[?keySpace=…]` | `--ranges [--key-space <space>]` |
| Register a key space | `POST /v1/ranges/register` | `--register-key-range <space>` |
| Remove a key space | `POST /v1/ranges/unregister` | `--unregister-key-range <space>` |
| Split at a key | `POST /v1/ranges/split` | `--split-range <space> --split-key <key>` |
| Run the merge pass | `POST /v1/ranges/merge` | `--merge-ranges` |

### Registration and propagation

Registration changes the local routing registry and seeds a covering `[-inf,+inf)` descriptor on
P0. The descriptor's partition is the one hash routing gives the space's placement group, or the
partition of a sibling space of that group that is already seeded (see *Placement groups* in
section 4), so a space starts on the same partition in both routing modes. A nonleader forwards the
seed request to the meta leader and waits for the descriptor to become locally visible. The routing
registry is in memory, but it is **reconciled from the committed range map** by the range-map store
itself, before it publishes each map it installs: at startup, restore, live range-map apply and P0
snapshot install. Nodes learn committed registrations through that map; operators need not manually
recreate the registry after restart.

The CLI still fans registration out to all configured endpoints and fails if any refuses. `--node`
targets one endpoint. Fan-out verifies visibility on those endpoints; it is not the replication
mechanism. `GET /v1/ranges` reports each node's current projection, so views can differ while a map
update is still applying.

| `status` | Meaning |
|---|---|
| `Seeded` | This call committed the initial whole-space descriptor. |
| `AlreadySeeded` | A covering descriptor was already visible; registration succeeded. |
| `Indeterminate` | A descriptor is not yet visible locally. The proposal or forwarded request may have succeeded; re-read the map and retry rather than assuming rollback. |
| `InvalidInput` | Empty key space, or a `/meta` schema-log space (never key-range routed). |
| `KeyRangeDisabled` | No data partition is available for seeding. |

A local pre-flip can transiently leave `KeyRange` routing with no descriptor while seeding is
unresolved. It is not a usable registration until the covering descriptor is visible.

### A worked sequence

```sh
# 1. Register the space (the CLI fans out to verify each configured endpoint).
kahuna-cli --register-key-range users

# 2. Write some keys.
kahuna-cli --set users/0100 --value alice
kahuna-cli --set users/0900 --value zoe

# 3. Look at the map: one range, both bounds open.
kahuna-cli --ranges --key-space users
#   Start key  End key  Partition  Generation
#   -inf       +inf     2          1

# 4. Split it.
kahuna-cli --split-range users --split-key users/0500

# 5. Two adjacent ranges on two partitions, tiling the space.
kahuna-cli --ranges --key-space users
#   Start key    End key      Partition  Generation
#   -inf         users/0500   2          2
#   users/0500   +inf         4          2
```

Split and merge **are** leader-only (the partition that owns the map also owns the partition
lifecycle). A node that does not lead refuses with `NotLeader` and, when gossip knows one, a
`leaderHint`; the CLI walks the endpoints for you.

### Split outcomes

`POST /v1/ranges/split` carries a `determinate` flag, and it is the field to branch on. A split is a
multi-step transaction — create the destination partition, quiesce the source, copy, commit the
cutover — and a failure in the later steps leaves the outcome genuinely unknown to the caller.

| `status` | `determinate` | What it means for you |
|---|---|---|
| `Succeeded` | ✓ | Two ranges now; `newPartitionId` serves the upper half. |
| `NotLeader` | ✓ | Nothing was attempted. Retry against the leader. |
| `NoRange` | ✓ | No descriptor covers that key — the space is unregistered or unseeded. |
| `InvalidSplitKey` | ✓ | The key is a range's start, which would leave an empty half. |
| `BelowMinRangeSize` | ✓ | Policy refused: one half holds no keys. Map untouched. |
| `PartitionCreationFailed` | ✓ (for the map) | The destination partition could not be created — usually leadership moved mid-call. No descriptor changed, though a partition may have been created and left unused. Retry: the next attempt allocates a fresh partition id. |
| `PartitionLimitReached` | ✓ | The split needs one more partition and was refused before anything was created: the cluster is at `--raft-max-partitions`, or the key space is at `--range-max-ranges-per-key-space` (the `reason` says which). Nothing changed and no partition is left unused. A retry gets the same answer until a removal or a merge frees a slot. |
| `TransferFailed`, `QuiesceFailed`, `CutoverFailed`, `ConcurrentSplit` | ✗ | **The map may still change.** Re-read `GET /v1/ranges` before concluding anything. |
| `Indeterminate` | ✗ | Leadership or transport was lost mid-split. Same advice. |

A fault-injection harness that treats an indeterminate outcome as "the split did not happen"
reports findings that are not real.

`POST /v1/ranges/merge` runs the same pass the periodic checker runs, across **all** key spaces —
there is no per-space variant, and the minimum size it enforces is configuration, not a request
parameter. It answers `Completed` with a count (0 means nothing was eligible) or `NotLeader`. It
never reports a count from a node that did not run the pass, which is the distinction the underlying
trigger cannot make on its own: it returns `0` on every non-leader.

### Manual splits

- Reproducing a split deterministically in a test or chaos run, instead of writing past a threshold
  and waiting out a sampling pass.
- Pre-splitting a key space you know is about to be loaded, so the first writes spread out.
- Cutting a hot range at a boundary you understand better than the sampler does.

Routine boundaries are the auto-splitter's job. Nothing here changes the split policy — a split this
surface refuses is one the trigger would refuse too, for the same reason.

### Tuning the policy from the command line

The count-based knobs (the load-based ones live in the
[load-based splitting guide](load-based-range-splitting-guide.md)):

| Flag | Default | Notes |
|---|---|---|
| `--range-split-threshold` | 1000 | Key count that triggers a split. **`0` disables auto-split entirely** — the checker is not started. On each pass the meta-partition leader reads every range to its end, keys and values, and splits a range above this value at the median of the whole range. A range at or below this value costs its own size, so once the ranges have split the cost of a pass grows with this value; a range above it is read in full once for each split. It reads a range it hosts from its own replica, and a range it does not host (under replica placement) from that range's partition leader. A walk that a refused page ends makes no decision and counts on `kahuna.range.split.incomplete_samples`. |
| `--range-split-min-range-size` | 10 | Minimum keys each half must keep. |
| `--range-merge-min-size` | 10 | Below this, adjacent ranges become merge candidates. **`0` disables auto-merge entirely.** |
| `--range-split-settle-window` | 10s | Post-split cooldown. Must be ≥ `--raft-min-leader-stability-ms`; startup fails otherwise. |
| `--range-move-settle-timeout` | 10s | Maximum time a split or merge waits, inside its quiesce, for the moving range's in-flight transactions to decide and settle before the cutover. `0` disables the wait — a range under sustained writes may then never split. Clamped to 15s. |
| `--range-move-quiesce-ttl` | 30s | How long a split or merge may hold its quiesce (the write fence on the moving range and the deadline on its descriptor). A move still running when the quiesce lapses refuses its attempt with `QuiesceExpired` instead of cutting over, because a write admitted after the catch-up copy would be unreachable once the range moves. Values below 1s are raised to 1s. |
| `--range-collection-interval` | 60s | Sampling cadence. See the warning below. |
| `--raft-max-partitions` | 0 | Most data partitions the cluster may hold; `0` means no bound. Every range is a partition with its own WAL, elections and heartbeats on each replica, so this caps that cost. Kommander's system leader enforces it, so set the same value on every node. Must not be below `--initial-cluster-partitions`. |
| `--range-max-ranges-per-key-space` | 0 | Most ranges one key space may hold; `0` means no quota. Keeps one hot key space from taking every slot under `--raft-max-partitions`. A policy, not a safety bound. |

A `0` on a threshold is not "no limit" — the corresponding background actor is never spawned, so the
feature is off.

`--raft-max-partitions` and `--range-max-ranges-per-key-space` are the exception: there `0` does mean
"no limit". When either bound refuses a split, the automatic splitters count it in
`kahuna.range.split.limit_refusals{reason="partition_limit"|"key_space_quota"}`, log one warning for
the episode, and stop asking: at the partition limit they pause until the committed partition map
shrinks (a removal or a merge) or `RangeSplitIndivisibleCooldown` (embedded only, 5 min) passes; at the quota they skip
that key space until it holds fewer ranges than the quota.

> **`--range-collection-interval` is not only a sampling cadence.** It also sets the session
> range-lock lease (twice the interval) and bounds the renewal sweep. Lower it to make splits fire
> sooner and you also shorten how long a range lock survives a slow participant. Kahuna refuses a
> value below the phase-two commit timeout rather than clamping it silently.

To make auto-split observable in a short run: `--range-split-threshold 20 --range-collection-interval 5`.

---

## 10. End-to-end: the life of a ranged write

A write to a key-range space, start to finish:

```
1. Client calls TrySet("users/0300", value).

2. KeyValueLocator → RangeRouting.Locate:
     KeySpaceRegistry says "users" is KeyRange mode.
     RangeMap.Find("users", "users/0300") → partition 6, generation 42.

3. Locator routes the request to partition 6's LEADER NODE,
   stamping it with routedGeneration = 42.

4. On the leader, the direct-write path (BaseHandler.ResolveDirectWritePartition →
   RangeRouting.ResolveForDirectWrite) re-derives the partition (partition 6) and checks it
   just before replicating:
     - is [users/0300] inside a quiesced sub-range?              → Quiesced, reject MustRetry.
     - current descriptor for "users/0300" still gen 42 on P6?   → Ok, proceed.
     - (if a split had bumped it to 43 or moved it)              → GenerationFenced, MustRetry.

5. The write replicates through partition 6's Raft log, applies to the
   node-global store, and the client promise resolves Set.

   --- meanwhile, a split of range [users/0250, users/0700) at users/0500 ---

6. RangeSplitter, on the P0 leader (system + meta):
     - creates partition 8 (CreatePartitionAsync, P0 leader),
     - commits a copy hold over [users/0500, users/0700), and copies that slice onto P8's log
       while it still accepts writes,
     - quiesces [users/0500, users/0700) (WriteFence on P6's leader + a replicated
       QuiescedUntil deadline on the descriptor, visible on every node),
     - reads the slice again and copies the rows that changed onto P8's log,
     - seals [users/0500, users/0700) in P6's log with generation 43,
     - MutateAsync cutover on P0: P6 keeps [0250,0500) gen 43,
       P8 gets [0500,0700) gen 43, old descriptor removed,
     - releases the quiesce.

7. A client that still thinks users/0600 → P6 gen 42 sends a write there.
   P6's fence sees gen 42 ≠ 43 (and it no longer owns 0600) → MustRetry.
   Client re-resolves → users/0600 → P8 gen 43 → retries → applied once.
```

---

## 11. Current limitations and future work

The backend is still **node-global and keyed by full key string**, rather than partition-prefixed.
That limits physical cleanup, but it no longer means that every node stores every partition.
With replication factor 0, voter nodes host all partitions. An explicit replication factor assigns
per-partition replica sets; a split or merge can move a range onto nodes that did not hold it before.
The [replication factor guide](replication-factor-guide.md) describes placement and replica moves.

Split and merge copy the moving rows to the destination replicas and hand off transaction state
before routing cutover. Both use a WriteFence range lock plus replicated descriptor quiesce; the
merge late-write window is not justified by shared storage. Quiesce deadlines and generation checks
must still hold when the source and destination leaders change during the move.

The remaining storage limitation is **orphan cleanup**. Source rows are retained after cutover:
a delete in a node-global backend could also remove rows the destination owns on the same node.
Partition-scoped storage would allow bounded physical removal without depending on current routing.
The current un-host purge filters rows by ownership rather than issuing a partition-prefix delete.
It also keeps each row that a range move holds, because a destination partition that the node hosts
can have its copy in the same row. A copy hold of a split keeps its rows until the hold is gone from
the map. A quiesce keeps them until one stamp lifetime after its deadline, because the cutover checks
the deadline before it proposes and can commit after it. When no stamp holds the range any more, a
later pass purges its owners that the node does not host.

### Other deferred work

- **Load and placement policy limits.** Load-based splitting and per-partition replica balancing
  are implemented; they are not deferred primitives. They remain subject to configured thresholds,
  admissible moves, cooldowns and transfer capacity. See the
  [load-based splitting guide](load-based-range-splitting-guide.md) and
  [replication factor guide](replication-factor-guide.md). Adding nodes does not guarantee a
  proportional increase in useful capacity.
- **Meta-range sharding** — if the meta partition (P0) itself gets hot, shard the descriptor map
  across several meta partitions (CRDB-style meta/meta ranges).
- **Serializability (SSI)** — the per-range locks are the foundation for a serializable
  isolation layer; that's a separate design.

---

## 12. Rules for changing this code

A condensed checklist — violating any of these silently corrupts the system:

1. **Ordinal comparisons everywhere.** Any new range bound / split key / lookup compares with
   `StringComparison.Ordinal`. A culture-aware compare is a silent ordering corruption.
2. **No gap / no overlap.** `RangeMap.Validate()` must hold at every observable step. The
   cutover `MutateAsync` is the *only* thing allowed to mutate descriptors.
3. **The fence catches stale routing.** Every stale-routed write returns `MustRetry` and retries
   to the correct partition — never double-applies. The descriptor `Generation` is the fence,
   and it's a Kahuna mechanism, not Kommander's.
4. **Both routing call sites must agree.** `KeyValueLocator` and the leader-side direct-write resolver
   (`BaseHandler.ResolveDirectWritePartition`) both go through `RangeRouting.Locate`. The local
   worker-actor hash router is a different thing — leave it alone.
5. **Never range-split the schema log.** `{db}/meta` (CamusDB's DDL log) must stay
   single-partition for total ordering — the registry rejects ranging it.
6. **Snapshot before checkpoint** in `RangeMapStore` — reversing it loses the map on restart.
7. **Key-range data lives on partition ≥ 1.** Partition 0 is the shared system + meta partition
   (coordinator + descriptor map, by log type) and never holds data. Splits allocate fresh
   higher-id partitions.
8. **Flag a missing Kommander primitive upstream.** Do not work around it in Kahuna.
9. **Ask the seal gate after the leadership check.** A new path that reads, writes or locks a key on the
   leader of a data partition asks `RangeSealGate` for the partition whose leadership it confirmed. The
   confirmation helpers of `LocatorRouting` that take a key or an interval do both.

---

## 13. File map

Everything lives under `Kahuna.Core/KeyValues/Ranges/` unless noted.

| File | Responsibility |
|---|---|
| `RangeDescriptor.cs` | The `(KeySpace, StartKey, EndKey, PartitionId, Generation)` record. |
| `RangeMap.cs` | Sorted descriptor set; `Find`, `FindIntersecting`, `Validate`. |
| `RangeMapStore.cs` | Replicated meta map on P0 (shared with the system coordinator by log type); `MutateAsync` (single writer); durable snapshot + checkpoint. |
| `RoutingMode.cs` | The `Hash` / `KeyRange` enum. |
| `KeySpaceRegistry.cs` | Per-key-space mode lookup (prefix before last `/`). |
| `DataPartitionRouter.cs` | Kahuna's hash assignment over user partitions `[1, N]`. |
| `RangeRouting.cs` | The single routing funnel: `Locate`, `IsKeyRange`, `FindDescriptor` / `IsQuiescedForWrite` (the one quiesce check behind every write path), the leader-side `ResolveForDirectWrite` (quiesce + generation fence) and the dispatch-time `HasKeyRangeMovedSinceAdmission`. |
| `RangeStateTransferService.cs` | The copy of a moving range, its held history and its transaction state onto the destination's log. |
| `KvStateMachineTransfer.cs` | The paged, checksummed page format of a range, and the transfer of range locks. |
| `RangeSeal.cs`, `RangeSealStore.cs` | The intervals that moves took away from each partition: applied from the partition's log, kept in one file, carried by its snapshot. |
| `RangeSealGate.cs` | Whether the leader of a partition may serve a key, an interval or an admitted write that a seal covers. |
| `RangeMoveRecovery.cs` | What follows a failed move: the release of its quiesce stamp and the lift of its seal. |
| `RangeSplitter.cs` | The split transaction: create → transfer → quiesce → seal → atomic cutover. |
| `RangeSplitPolicy.cs` | Split-key selection (median / hot-tail), thresholds, min-size guard. |
| `RangeSplitTrigger.cs`, `RangeSplitCheckerActor.cs` | Auto-split sampling + orchestration. |
| `RangeMerger.cs` | The merge transaction (inverse of split). |
| `RangeMergeTrigger.cs`, `RangeMergeCheckerActor.cs` | Auto-merge candidate-finding + orchestration + `pendingRemovals` retry. |
| `RangeDescriptor.cs` | The routing record, including the replicated quiesce (`QuiescedUntil`, `QuiesceOwner`, and the quiesced sub-range). |
| `KeyValueLocator.cs` *(parent dir)* | Request routing: `LocateRange`, multi-range scans/buckets, range locks. |
| `Handlers/BaseHandler.cs` *(parent dir)* | The leader-side direct-write resolver (`ResolveDirectWritePartition`) — the second routing site, the write-path generation fence, and the binding quiesce refusal. |
