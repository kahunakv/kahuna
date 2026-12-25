# Kahuna Key/Value caching and eviction guide

This guide explains how Kahuna keeps key/value data in memory, how it decides what to keep and what
to throw away, and why those choices are safe. It is written for two audiences:

- **Users** running Kahuna (directly or as the storage engine behind a database such as CamusDB) who
  want to understand memory behavior, tuning knobs, and what to expect at scale.
- **Developers** maintaining the code who need the mental model and the invariants that must hold.

---

## 1. Overview

Kahuna is a distributed key/value store. Keys are spread across many independent **partitions**, and
keys are also assigned to **actor shards** — single-threaded workers that process their keys one
at a time. Actor shards and Raft partitions are different: one actor can own keys from several
partitions, and a partition's keys can span actors. Because an actor is single-threaded, it never needs locks for its own data, but
it also means any slow operation inside an actor stalls every other request for that partition. The
eviction design follows from this: **all the bookkeeping below is built to keep per-request work small
and predictable.**

Each actor holds its keys in an **in-memory cache**. Depending on the key's durability, that cache is
either a fast copy of data that also lives on disk, or the only place the data exists:

- **Persistent keys** are written through to a durable backend (RocksDB or SQLite) and also
  replicated through the Raft consensus log. The in-memory copy is a *cache*: if it's dropped, the
  next read transparently re-loads it from disk. Evicting a persistent key frees memory and loses
  nothing.
- **Ephemeral keys** live only in memory. They are meant for short-lived, best-effort data (think
  leases or transient coordination state). Evicting an ephemeral key *does* lose it — that is by
  design, and callers choosing `Ephemeral` accept it.

> **Concept — durability.** "Durable" means *survives a crash*. Persistent keys are durable because
> they are on disk and in the replicated log. Ephemeral keys are not durable; they trade safety for
> speed and simplicity.

Because memory is finite, each actor has a **budget**. When it exceeds the budget, a background
**collector** reclaims memory by removing entries. The rest of this guide is about how the budget
works, how the collector decides what to remove, and the safety rules that make removal correct.

---

## 2. The in-memory store

Inside each actor, keys are kept in a **B-tree** ordered by key. A B-tree is a balanced, sorted
structure that keeps related keys near each other on disk-page-sized nodes, which makes ordered
range scans efficient. Beside the tree sits an **ordinal hash index** over the same entries; a
single-key lookup (a get, an exists, a lock check, a write that loads its base) goes through the
index, because a cold tree lookup at a million resident keys costs 700-850 ns of pointer chasing
while the hash index answers in about 100 ns. The two structures are mutated only through the
store's insert and remove funnels, so they always hold the same keys and the same entry objects.
The index costs about 48 bytes per resident key, and the tree about 44 bytes per key when its leaves
are half full. The actor's byte budget counts both. The index starts at an eighth of
`MaxEntriesPerActor`, so it reaches the cap in three doublings.

> **Concept — sorted order.** A database asking Kahuna to "read all rows of a table" is
> asking to "read every key with this prefix, in order." A sorted store answers that by
> walking a contiguous slice instead of hunting all over memory.

Every stored value is a `KeyValueEntry`. Beyond the obvious fields (value bytes, revision number,
expiration time) it carries some bookkeeping the eviction system relies on, introduced in the
sections below.

---

## 3. Budgets: how much memory an actor may use

An actor is "over budget" when either of two limits is exceeded:

| Limit | Default | Meaning |
|-------|---------|---------|
| `MaxEntriesPerActor` | 50,000 | Maximum number of cached keys. |
| `MaxBytesPerActor` | 256 MiB | Approximate maximum bytes of cached data. |

The byte figure is an *estimate*. For each resident key it counts:

- the key's characters and its slots in the tree and the hash index;
- the `KeyValueEntry` object (360 bytes) and its value bytes;
- the archived revisions and the MVCC entries of the key;
- the key's published head record ([section 7.1](#71-point-reads-that-skip-the-actor-published-head-records)):
  about 176 bytes, and more when the record carries a copy of the key's write intent and MVCC table.
  The record shares the value bytes with the entry, so they are counted once.

Object sizes are constants for the 64-bit runtime, and a calibration test fails when a constant is
below the measured size of its object. The estimate also folds in the overhead of the helper
structures (described next) so that their growth is visible to the budget and can trigger
reclamation.

Cache budgets apply to actor instances, not Raft partitions. Kahuna constructs `KeyValueWorkers`
actors for each durability (persistent and ephemeral), so budget targets scale with those actor
counts. They are eviction targets, not a hard process-memory ceiling: pinned/dirty entries and
durable stores, snapshot buffers, WAL and backend caches can add memory beyond them. Cold keys are evicted and re-read from disk on demand; hot
keys stay cached. This is the same "cache hot data, fall back to disk" model used by large-scale
databases.

---

## 4. The collector: when and how reclamation happens

Reclamation is done by the **collector**, which runs inside the actor (so it competes with normal
requests for that single thread). Two rules keep it cheap:

1. **It only runs when over budget.** A collect pass is considered roughly every few hundred
   operations, but it does real work only if the actor is above its limits.
2. **It does bounded work per pass.** A single cycle both *evicts* at most `CollectBatchMax`
   (default 1,000) entries **and** *inspects* at most that many — the expiry heap and the LRU walk
   stop after `CollectBatchMax` looks even when those entries turn out to be ineligible (dirty or
   intent-held) and nothing is reclaimed. If more work remains, it schedules a follow-up rather than
   running long. The LRU walk keeps a **cursor** so each follow-up resumes where the last one stopped
   instead of re-scanning a large pinned prefix; once a full pass completes it stops re-scheduling.

**A single collect cycle never scans the whole store.** A naive design
would walk every cached key each cycle looking for things to remove; with hundreds of thousands of
keys — or a store where most entries are temporarily pinned — that walk would freeze the partition
repeatedly. Instead, the collector consults three purpose-built structures that are kept up to date as
keys change, and caps how many entries it *looks at* per mailbox turn, so one cycle's cost is bounded
by the batch budget, not by how much is cached or how much is currently ineligible.

### 4.1 Tombstone queue — reclaiming deleted keys

When a key is deleted, its entry isn't removed immediately; it becomes a **tombstone** (a marker in
the `Deleted`/`Undefined` state). Tombstones exist briefly so that concurrent readers and the
replication machinery see a consistent "this key is gone" answer.

> **Concept — tombstone.** A gravestone for a deleted key: the data is gone, but a marker remains so
> the system can distinguish "deleted" from "never existed" until everyone has caught up.

Each new tombstone's key is pushed onto a simple **first-in-first-out queue**. The collector drains
this queue to find deletable entries directly, instead of searching for them. Before removing one it
re-checks the entry is still a tombstone — if the key was re-created in the meantime, the stale queue
entry is harmlessly skipped.

### 4.2 Expiry heap — reclaiming entries whose time is up

Keys can be given a **time-to-live (TTL)**: an expiration timestamp after which they should vanish.
To reclaim them without scanning, every key with a TTL is tracked in a **min-heap** ordered by
expiration time.

> **Concept — min-heap.** A structure that always hands you the smallest item first. Ordered by
> expiration time, it always offers the *soonest-to-expire* key next.

The collector pops from the heap while the earliest entry is already past its deadline, and **stops
at the first key that hasn't expired yet** — because nothing later in the heap can be more overdue.
This makes expiry reclamation cost time proportional to the number of *expired* keys, not the total.

Because an entry's TTL can be extended (pushing its deadline later), the heap can contain stale
entries for a key. That's fine: when the collector pops one, it re-checks the live entry's actual
expiration and discards the pop if it no longer matches.

### 4.3 LRU list — reclaiming cold keys to stay under budget

After tombstones and expired keys are reclaimed, the actor may still be over budget because it
is caching more *live* keys than the limit allows. Now it must evict some genuinely valid data — and
it should evict the data least likely to be needed again. The standard heuristic is **least-recently-
used (LRU)**: throw out whatever hasn't been touched for the longest time.

> **Concept — LRU.** "Least Recently Used." If you must drop something from a cache, drop what you
> haven't touched in the longest time, betting that recently used items will be used again soon.

Kahuna implements LRU with an **intrusive doubly-linked list** woven through the entries themselves:

- Every cached entry has two extra links, to the entry "colder" than it and the one "hotter" than it.
- The list has two ends: the **head** is the coldest entry; the **tail** is the hottest.
- Whenever a key is read or written, it is moved to the tail (it just became the hottest).
- To evict, the collector walks from the head (coldest) and removes entries until back under budget.

> **Concept — intrusive list.** "Intrusive" means the link pointers live inside the
> data objects, not in a separate container. Moving an entry to the hot end or removing the coldest
> one is a couple of pointer updates — constant time, no searching, no sorting. This is what lets the
> cache stay accurate *and* cheap even with hundreds of thousands of keys.

An earlier approach sampled a handful of random keys and evicted the oldest of the sample. That is
cheaper to bolt on but inaccurate — it can evict a key that's about to be used again. The intrusive
list gives true recency ordering at the same constant per-access cost.

---

## 5. The two safety rules

The collector may *consider* any entry, but it will **never** evict one that violates either rule
below. These rules make "drop data to save memory" safe. The collector also keeps an entry while the
read pin of a transaction is on its way to it, which protects the transaction and not the data
([section 7.1](#71-point-reads-that-skip-the-actor-published-head-records)).

### 5.1 Never evict an entry with an in-flight intent

While a key is being written or replicated, its entry carries an **intent** — a `WriteIntent` (a
transaction is modifying it) or a `ReplicationIntent` (a committed change is still propagating). An
entry with a live intent is in the middle of an operation, so evicting it would corrupt that
operation. The collector skips such entries entirely.

> **Concept — write intent.** A "reserved" sign on a key: a transaction has claimed it and may be
> about to change it. Other operations must respect the claim, and the cache must not drop the entry
> out from under it.

### 5.2 Never evict an entry whose latest change isn't on disk yet

When a persistent key is committed, the change is applied to the in-memory entry **immediately**, but
the write to the durable backend happens slightly later, in batches, on a background timer. For a
short window the in-memory copy is *newer than disk*.

Evicting a persistent key is safe because the next read re-loads it from disk. During that window,
disk is stale. If the collector evicted the entry right then, the
next read would fall back to disk and return the **old** value (or "not found" for a brand-new key).
That's a correctness violation — a reader would not see a write that already succeeded.

To prevent this, each entry records the highest revision known to be safely on disk
(`FlushedRevision`). An entry is considered **dirty** while its current revision is ahead of that and
it was modified recently enough that the background flush may not have completed. The collector never
evicts a dirty entry. Once the flush window has comfortably passed, the entry becomes eligible again.

> **Concept — dirty vs. clean.** A *dirty* cache entry holds changes not yet saved to durable
> storage; a *clean* entry's contents are already safely persisted. You can drop a clean entry freely
> (you can always reload it); dropping a dirty one would lose or hide a change.

The same rule protects deletes: a delete that hasn't reached disk yet must not be evicted, or a read
could resurrect the old value from the stale on-disk copy.

> **Note on the safety window.** Kahuna currently judges "recently modified" with a time window
> (comfortably larger than the background-flush interval) rather than a precise per-write
> confirmation. This keeps the actor decoupled from the background writer. The trade-off: an entry is
> pinned in memory a little longer than strictly necessary, and a pathologically slow flush is
> covered by the window's generous floor.

---

## 6. Keeping per-entry metadata bounded

Two kinds of per-entry history could otherwise grow without limit. Both are trimmed *inline*, exactly
where they grow, so the collector never has to sweep the whole store to bound them.

- **Revision history.** Each entry keeps a small number of recent prior versions so that
  point-in-time ("as of") reads can be answered from memory. This history is trimmed back to
  `RevisionRetention` (`--revisions-to-cache`, default 4) every time a new revision is archived, **except** that unflushed
  revisions and the boundary of a registered snapshot hold are retained beyond the count. Flush
  lag can therefore grow the archive. A disk fallback that could miss an unflushed revision is
  fenced with `MustRetry`; see the [MVCC guide](mvcc-snapshot-floor-guide.md).
- **Transaction snapshots (MVCC).** While transactions are in flight, an entry may hold per-
  transaction snapshots used for isolation and conflict detection. When a transaction resolves
  (commits, rolls back, or releases its lock), its own snapshot is removed and any expired snapshots
  left by other transactions are cleaned up at the same time.

> **Concept — MVCC.** "Multi-Version Concurrency Control." Instead of blocking, the store keeps
> multiple versions of a value for historical reads and per-key transaction observations. Latest
> transactional observations do not automatically form one fixed snapshot across all keys. Those extra versions
> must be cleaned up once no transaction needs them.

> **Maintainer invariant.** Because the collector no longer trims metadata, these inline trims are
> the *only* enforcement. Any new code path that archives a revision or resolves a transaction must
> perform the corresponding trim, or that history can grow unbounded.

### 6.1 Retained payload bytes and the garbage collector

Every committed value stays referenced for as long as its key is resident: as the head, then as an
archived revision, and by the writer's row until the flush lands. Allocated in gen0 like every request
payload, it survives the first collection and is copied into gen1, then into gen2. At tens of thousands
of kilobyte-sized writes per second that copying is the bulk of every gen0 and gen1 pause. Two options,
both off by default, shrink that volume:

- **`PinnedValuePayloads`** (`--pinned-value-payloads`; embedded `EmbeddedKahunaOptions.PinnedValuePayloads`).
  When a committed value becomes a resident head the actor copies it into an array on the **pinned
  object heap**, which is collected only with gen2 and never compacted, so the payload is written once
  and never moved again. The wire array dies young. Published heads, revision entries, persistence rows
  and zero-copy responses share the retained array exactly as they shared the wire array, so nothing
  copies on read. Costs one copy per write. Payloads shorter than `PinnedValuePayloadMinBytes`
  (`--pinned-value-payload-min-bytes`, default 256) stay on the normal heap.
- **`TrimFlushedRevisions`** (`--trim-flushed-revisions`; embedded `EmbeddedKahunaOptions.TrimFlushedRevisions`).
  A persistent key's archived revisions stay resident only until the background writer confirms them on
  disk: the archive-time trim drops every flushed revision, and the flush acknowledgement drops the
  revisions it confirms. The resident archive then holds the revisions still queued for the writer, the
  floor-boundary revision a snapshot hold pins, and nothing else. An as-of or by-revision read of a
  flushed revision takes the disk-fallback path. Ephemeral keys have no disk copy and keep the full
  `RevisionRetention` window. A snapshot read that hydrates a key from disk still installs its recent
  revisions into the archive; the next flush acknowledgement or write trims them again.

Measure before turning either on: `scripts/gc-bench.sh` runs a standalone node under `kahuna-bench`
with `dotnet-counters` attached and prints the GC pause share, the gen1 growth per gen0 collection,
the pinned object heap size and fragmentation, and the benchmark latencies. On the memory storage
backend the backend itself keeps every revision as a managed row, and Kommander keeps the Raft log
entries in memory; both populations are outside the actor and are not reduced by these options.

---

## 7. Reading data back: scans and disk fallback

Two read shapes interact with the cache differently, and the distinction matters at scale.

- **Single-key reads** check the cache first; on a miss for a persistent key they load from the
  backend and (usually) re-cache the entry.
- **Range scans** ("read everything with this prefix, in order") come in two forms:
  - **Paginated range scan** streams results one bounded page at a time using an opaque **cursor**,
    merging the in-memory and on-disk views as it goes. It carries a consistent point-in-time
    snapshot across pages and has no fixed size ceiling — you page until there's no more. This is the
    path to use for large or full-table iteration, and it never materializes the whole result in
    memory at once.

    > **Concept — cursor.** A bookmark. Instead of returning a million rows in one giant response,
    > the server returns a page plus a cursor that says "resume here," so memory use stays flat no
    > matter how big the result is.

  - **Non-paginated prefix/bucket scans** return the whole matching set in one call and are therefore
    capped (currently 4,096 entries). They're for small, known-bounded prefixes; for anything that
    might be large, use the paginated scan.

A range scan may encounter keys that live only on disk (they were
evicted). It reads those without forcing them back into the cache, so a big scan doesn't blow the
budget or disturb the recency ordering of the keys that are hot.

**Key order on RocksDB.** Every backend page is the first keys at or above its start, in key order,
and the 4,096-entry cap keeps the first keys in that order. The RocksDB backend stores a key as rows
named `key~CURRENT` and `key~<revision>`, so its walk meets the head of `x` after every row of `x_a`:
`_` sorts below `~`. When the walk stops at its page limit, the backend reads the heads of the proper
prefixes of the last key, and of that key followed by `~` up to `~CURREN`, with one batched lookup.
Then it sorts the page and cuts it back to the limit. A key that does not exist costs a bloom filter
probe. `kahuna.scan.passed_head_lookups_total` counts the lookups, and
`kahuna.scan.passed_heads_found_total` counts the heads they found. A non-zero found rate means that
the scanned ranges hold keys that are proper prefixes of other keys.

**Deleted keys on RocksDB.** A deleted key keeps one row on disk, its delete record, because that row
holds the revision that the next write of the key continues from. A range whose keys were deleted
over time holds one such row for each of them. A paginated range scan on RocksDB steps over these
rows: it reads the state of each row without a copy of the row, and it leaves the row out of its
page. When a scan walks 64 or more delete records with no live key between them, the backend records
that run in memory. A later scan that meets the run moves past it with one seek. The cost of a scan
then follows the live keys of its range.

- A write of a key inside a recorded run removes the run before the write reaches disk. The next scan
  walks those rows again and records the runs on the two sides of the key.
- A write that lands while a scan reads a page affects that page read only when the key is inside the
  range of the scan. The page read then reads a recorded run that holds the key row by row, and it
  records no run over the key. A write of a key outside the range changes nothing for the scan. A page
  read keeps a maximum of 128 such keys; with more, it uses no recorded run and records none.
- A latest scan reads the stored head of each key that has a prepared intent, when it stepped over
  that head. An intent that arrives during the scan, on a key whose head the scan stepped over, makes
  the page answer `MustRetry`. The next attempt reads the head.
- A snapshot scan steps over a delete record only when the delete was committed at or before the
  snapshot. A newer delete record stays in the page, because the key can have a version at the
  snapshot.
- The recorded runs are not stored. The first scan of a range after a restart walks its delete
  records one time.
- One page read steps over a maximum of 65,536 delete records one by one. After that it returns
  delete records as rows, so the page fills and the scan continues with the next page.
- The delete records stay on disk. Their removal needs a replicated operation, which is a different
  change.

The backend keeps a maximum of 1,024 runs and drops the one with the fewest rows when it has more.
`--disable-rocksdb-dead-run-stepping` (`RocksDbStepOverDeadRuns = false` for an embedded node) turns
this off, and every delete record is then a row of its page. The rows a scan returns are the same in
the two modes.

| Metric | Meaning |
|---|---|
| `kahuna.scan.dead_rows_stepped_total` | Delete records that scans stepped over one by one. A high rate on a range that returns few rows means that no scan recorded the range yet, or that writes keep removing its runs. |
| `kahuna.scan.dead_run_seeks_total` | Seeks that moved a scan past a recorded run. |
| `kahuna.scan.dead_runs_recorded_total` | Runs that scans recorded, new or joined with a run next to them. |
| `kahuna.scan.dead_runs_dropped_total` | Recorded runs that a write of a key inside them removed. |
| `kahuna.scan.dead_runs_refused_total` | Runs that a scan walked and did not record, because a write of a key inside them landed during the walk. |

**What one scan cost.** Each page of a paginated range scan carries a `KeyValueScanObservation`
(`KeyValueGetByRangeResult.Observation`) that tells you what the page cost the serving node:

| Field | Meaning |
|---|---|
| `EntriesInspected` | Entries the walk touched, live or dead. Every page except the last also evaluates one key past its limit, and the next page evaluates that key again. |
| `DeadEntriesSkipped` | Touched entries the page did not return: tombstones, expired entries, keys with no version at the read timestamp. On RocksDB this includes the delete records the scan stepped over one by one, and not the ones a seek moved it past. |
| `RevisionRowsExamined` | Revision-history rows read on disk. On RocksDB every write stores a revision row next to its head, so a key written once costs one row. The memory and SQLite backends count one row per as-of lookup. |
| `RevisionRunSeeks` | Seeks that jumped the rest of a key's revision rows (the same events as `kahuna.scan.revision_run_seeks_total`). |
| `IntentsMerged` | Committed prepared intents applied to the page. |
| `PageRetries` | Transient retries of the page before it was served. A retried page reports the sum over all of its attempts. |
| `ServedRemotely` / `DiskFallback` | A peer served the page / the page merged a disk read. |

To total a streamed scan, pass a `KeyValueScanObservationSink` to `IKahuna.LocateAndScanRange` and
read it when the enumeration ends. A null observation means the cost is unknown (a peer on an older
build served the page). It never means zero. The sink counts such pages in `PagesUnobserved`, and
its `Total` is exact only when that count is zero. Observations are advisory and never change
paging, retries or results.

#### Scan pages that wait

A page that has to be retried carries a `KeyValueScanBlocker` (`KeyValueGetByRangeResult.Blocker`): the
rule that kept it from being served, the first key the rule applied to, and the transaction that holds
the key when the rule involves one. The leader that refused the page supplies it, and it travels to the
node that asked. A reader that gives up names it in its message: a range scan that used its retry
budget, the copy of a split or a merge, and a range export.

`kahuna.scan.pages_blocked_total{rule}` counts the refused attempts on the node that served them. One
page that waits counts once for each attempt.

| Rule | Tag | What the page waits for |
|---|---|---|
| `ReplicationIntent` | `replication_intent` | The replication of a direct write of the key. |
| `ClaimedIntent` | `claimed_intent` | A foreign write intent that the commit of its transaction claimed. Its commit timestamp can be at or below the snapshot. |
| `PreparedWriteIntent` | `prepared_write_intent` | A foreign write intent with a commit timestamp at or below the snapshot. |
| `UndecidedIntent` | `undecided_intent` | A durable prepared intent whose decision this node does not know. |
| `UnflushedHistory` | `unflushed_history` | The flush of revisions that the snapshot can need. |
| `HeadNotRead` | `head_not_read` | A new read of the page, because an intent arrived after the read stepped over the key. |
| `ReadRefused` | `read_refused` | Room in the queue of the backend read scheduler. No key is involved. |

A page without a blocker was refused before a scan handler evaluated a key, for example at a leader
change, or by a peer on an older build. The message then says `no key named`.

### 7.1 Point reads that skip the actor: published head records

A point read of a resident key does about a microsecond of work on the actor, and pays a mailbox
round trip for it: one thread-pool item to wake the actor, one to resume the caller. On a busy
leader the wait in that queue is most of the read's service time. The actor therefore **publishes**
a copy of each resident head beside its store, and the read path answers from that copy on the
caller's thread when it can prove the actor would answer the same.

- **What is published.** An immutable record per resident key with a `Set` head, no replication
  intent (direct write in flight) and no parked committed head. The record carries the value,
  revision, expiry and commit stamp. It also carries the owner of the write intent on the key, when
  there is one, and a copy of the key's MVCC table: for each transaction with an entry there,
  whether the entry is a read pin at this head, a read pin at another revision, or a staged write.
  A key with more than 16 MVCC entries publishes none of them. Tombstones and undefined stubs have
  no record.
- **When it changes.** Every setter of a head or intent field on the resident entry retracts the live
  record first (one flag), so a reader never sees a torn or superseded head. So does every change of
  the MVCC table: an entry added, replaced or removed, and a change of an entry's revision, stamp or
  staged state. The actor republishes at the end of the turn, after the handler finished and before
  the reply leaves, so a record is never older than the state a reply was built from.
- **What sends a read back to the actor.** A by-revision read; a read issued from inside an actor
  turn; a snapshot read below the head's commit time, or at a timestamp the node's clock has not
  passed; a retracted or missing record; a live prefix lock on the actor; a committed head the
  replicator has sent to the actor but the actor has not processed yet (noted per key before the
  apply of the entry ends, so the leadership check cannot outrun the actor); a newer head in the
  unflushed-writes overlay; a durable prepared intent that the head does not include; an expired
  head. The reader checks the record a second time after these guards, because a head installed
  while it read them retracts the record.
- **Durable prepared intents.** An intent that is not decided makes the actor wait for the decision,
  and a committed intent that is not installed yet is served from the intent, so both go to the
  actor. An intent stays in the store after its commit reached the head, until its settlement removes
  it. For such a key the actor answers with the head, and so does the record. The head includes the
  intent when it is at a later revision, or at the intent's revision with the intent's commit
  timestamp or a later stamp.
- **Write intents.** A write intent (a point lock, a staged write, a prepared write) does not hold
  back a latest read on the actor, and the record under it is the committed head. Two reads go to
  the actor under a write intent. A read at a timestamp, because the actor waits for the intent or
  records the timestamp on it as a commit floor. The first read of the key by a transaction that
  asked to wait for the intent of another transaction (`KeyValueIntentWait`), because the actor
  parks that read.
- **Transactional reads.** The record states what the reading transaction holds on the key.
  - Nothing: a latest read is the transaction's first read of the key. The read is served, and the
    actor receives a `RecordReadPin` control message that carries the record, so it leaves behind the
    MVCC pin the actor path would have created. The message takes the mailbox ahead of the
    transaction's next request for the key, so a later write of the key is still validated against
    the revision the transaction read.
  - A read pin at the head of the record: the actor answers the pinned bytes, which are the bytes
    of the head. The record answers the read, and no message goes to the actor.
  - A staged write, or a read pin at another revision: the actor answers. It returns the staged
    value, or `Aborted` for a head that moved past the pin.

  A statement read owns only its staged writes, so a pin does not send it to the actor.
- **Pins on their way to the actor.** Between a first read and the landing of its pin, no record
  shows the transaction. The reader registers the pin before it sends it, and the actor ends the
  registration when the pin is in the MVCC table. A second read of the key by the transaction finds
  the registration. It is answered from a record of the same head without a second pin, or by the
  actor when the head changed. The transaction cannot read two heads of one key without the actor's
  revision check.
- **The collector.** A read served from the record stamps the record, not the entry, so a key that is
  hot only through published reads would look idle in the LRU list. The collector folds the record's
  stamp in before it judges an entry idle or cold, and moves such an entry to the hot end instead of
  evicting it.
- **Eviction and pins on their way.** A pin needs the entry to land on. The collector retracts the
  records of the entries it selected, and then reads the registered pins one time. It keeps each entry
  that has one, publishes its record again and moves it to the hot end. A reader that registers its pin
  after that finds its record retracted, so it does not serve the read. The read goes to the actor,
  which loads the key and pins what it answers, and the late pin is dropped if it finds no entry. A
  registration does not hold an entry past the maximum lifespan of a session (the maximum transaction
  timeout plus 30 seconds), counted from the start of its transaction. The eviction of a whole
  partition keeps no entry. The next write of a transaction whose pin was on its way then answers
  `Aborted`, which is retryable, and the actor logs a warning that names the key and the transaction.

The path is on by default (`PublishedHeadReads`; `--disable-published-head-reads` on the server,
`EmbeddedKahunaOptions.PublishedHeadReads` embedded). With it off the actors publish nothing and
every point read takes the mailbox. The `kahuna.kv.read.stage` histogram tags its `actor` stage
with `path=published` or `path=actor`, so the share of reads each path serves and the cost of each
are visible per node.

The `kahuna.kv.read.fallback` histogram records each read that took the actor path under the guard
that refused the record, in the tag `reason`. Its value is the time of the actor step, so the count
of a reason is its share of the actor path and the mean is the cost of that kind of read.

| `reason` | The guard that refused the record |
|---|---|
| `disabled` | Published head reads are off on the node. |
| `read_kind` | A by-revision read, a read from inside an actor turn, or a transactional snapshot read in the default read mode. |
| `snapshot_bound` | A timestamp at or ahead of the node's clock, or one that an installed partition or a moved range may not hold the history for. |
| `snapshot_below_head` | A timestamp below the commit time of the head. |
| `absent` | No record: the key is not resident, is a tombstone, or was never published. |
| `retracted` | The actor is changing the key in its current turn. |
| `replication_intent` | A direct write of the key is in flight. |
| `parked_head` | A committed head is parked on the entry. |
| `prefix_lock` | The actor holds a prefix lock. |
| `pending_apply` | A newer committed head waits on the actor's mailbox. |
| `unflushed` | The unflushed-writes overlay holds a newer head. |
| `prepared_intent` | A durable prepared intent that the head does not include. |
| `write_intent` | A read at a timestamp, under a write intent. |
| `intent_wait` | A transaction's first read that asked to wait for the write intent of another transaction. |
| `mvcc_staged` | The reading transaction staged a write on the key. |
| `mvcc_pin_moved` | The reading transaction holds a pin that is not at the head. |
| `mvcc_held` | The key holds more MVCC entries than a record carries. |
| `pin_in_flight` | A pin of the reading transaction, from another head, has not landed. |
| `expired` | The head is past its expiry. |

---

## 8. Observability

When the collector evicts anything, it emits a single summary line reporting how many entries were
reclaimed and the breakdown by source — **tombstone**, **expired**, and **lru** — along with the
resulting store size, byte estimate, elapsed time, and whether a follow-up pass is queued (the
*backlog* flag, meaning it hit the per-cycle cap while still over budget). If you see frequent
backlog or large `lru` counts, the actor is under sustained memory pressure and the budget may be
too small for the workload.

---

## 9. Tuning summary

| Knob | Default | Raise it to… | Lower it to… |
|------|---------|--------------|--------------|
| `MaxEntriesPerActor` | 50,000 | cache more keys per actor (more memory, fewer disk reads) | cap memory harder |
| `MaxBytesPerActor` | 256 MiB | cache more/larger values per actor | cap memory harder |
| `CollectBatchMax` | 1,000 | reclaim faster under bursty pressure (longer pauses) | keep collect pauses shorter |
| `RevisionRetention` (`--revisions-to-cache`) | 4 | answer more "as of" reads from memory (ephemeral keys have no disk fallback) | shrink per-entry history |
| `DirtyObjectsWriterDelay` | 1,000 ms (embedded) | batch disk writes more aggressively | flush sooner (smaller dirty window) |
| `PublishedHeadReads` | on | — | turn it off to send every point read through the actor (diagnosis only) |
| `PinnedValuePayloads` (`--pinned-value-payloads`) | off | keep committed payloads out of the gen0/gen1 copy path (one copy per write) | — |
| `PinnedValuePayloadMinBytes` (`--pinned-value-payload-min-bytes`) | 256 | leave more small payloads on the normal heap | pin smaller payloads too |
| `TrimFlushedRevisions` (`--trim-flushed-revisions`) | off | keep archived revisions resident only until flushed (as-of reads of flushed revisions go to disk) | — |

General guidance:

- If reads frequently miss the cache and hit disk, the budget is too small for the working set —
  raise `MaxEntriesPerActor` / `MaxBytesPerActor` or adjust the actor-worker count. Adding Raft
  partitions alone does not create more cache actors.
- If collect pauses are noticeable, lower `CollectBatchMax` so each pass does less at once.
- Remember these cache limits are **per actor**; total process memory includes other stores and buffers.

---

## 10. Mental model

Each actor shard has a sorted in-memory cache with a per-actor eviction budget, separate from Raft partitions.
Deleted keys, expired keys, and cold keys are reclaimed by a collector that consults a tombstone
queue, an expiry heap, and an intrusive LRU list, and inspects at most a batch's worth of entries per
cycle — resuming via a cursor and a self-scheduled follow-up rather than scanning the whole store on
one mailbox turn. Two rules keep reclamation safe: never drop an entry that's mid-
operation (has an intent), and never drop one whose latest change might not be on disk yet (is dirty).
Persistent data dropped from the cache is harmless because reads fall back to disk; ephemeral data is
memory-only by design. Per-entry history (revisions and transaction snapshots) is trimmed where it
grows, not by scanning. The result is a cache that stays accurate and bounded while keeping every
per-request operation cheap and predictable.
