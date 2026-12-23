# Kahuna shared RocksDB memory guide

This guide explains how Kahuna can make its **two RocksDB instances share one memory budget** instead of
paying for two. It is written for two audiences:

- **Operators** running Kahuna who want to bound and reduce process memory, and need to know how to turn
  the feature on, how to size it, and what to watch.
- **Developers** maintaining the code who need the mental model, the wiring, and the ownership rules that
  must hold.

The feature is **opt-in and additive**: with it off (the default) Kahuna behaves byte-for-byte as before.
It changes only in-process memory objects — never the on-disk format, WAL semantics, recovery, or wire
behaviour.

---

## 1. Overview

A Kahuna node that persists to RocksDB runs **two independent RocksDB databases**:

1. The **KV/locks persistence backend** — random point lookups, range scans, revision writes, prune
   sweeps, and checkpoints.
2. Kommander's **Raft write-ahead log (WAL)** — sequential append, tail reads, and truncation on the
   consensus hot path.

Keeping them separate is deliberate: it insulates the consensus log from the data path, so a KV
compaction storm cannot stall Raft appends. We do **not** merge them into one database.

But two separate databases means two separate memory footprints. RocksDB's memory is dominated by two
things:

- the **block cache** — cached SST data blocks, the main *read* memory cost;
- **memtables** — in-RAM write buffers, one set per column family, the main *write* memory cost.

By default the backend keeps a private 256 MiB block cache, and the two databases never share anything:
two block caches, two unbounded memtable footprints, two budgets. On a memory-constrained node one
bounded budget would serve both.

**Shared RocksDB memory** lets Kahuna create **one** block cache and **one** write-buffer manager (WBM)
and hand the same pair to both databases:

```
   sharing off:   [ backend: cache A + memtables A ]   [ WAL: cache B + memtables B ]
                                                         two independent budgets

   sharing on:    [ backend ]──┐                ┌──[ WAL ]
                               ├── one cache ─────┤
                               └── one WBM ───────┘
                                  one unified budget
```

The two databases keep their own paths, files, and column families. Only the *memory objects* are shared.

---

## 2. Shared and unshared resources

| Resource | Shared? | How |
|---|---|---|
| **Block cache** | ✅ | One cache applied to every column family of both databases. |
| **Memtable budget** | ✅ | One write-buffer manager, cost-charged into that same cache, attached to both databases. |
| **Background thread pools** | already shared | Both databases use RocksDB's process-wide default env — nothing to do. |
| **On-disk data / column families** | ❌ | Each database keeps its own path, files, and CFs. |
| **WAL semantics, recovery, wire format** | ❌ unchanged | The feature only touches in-process memory objects. |

Because the memtable budget is **cost-charged into the block cache**, one number bounds *both* cached
blocks and memtable memory across *both* databases:

```
   ┌───────────────── total budget (block cache) ─────────────────┐
   │  cached SST blocks          │  memtable charge (≤ memtable budget)  │
   └──────────────────────────────────────────────────────────────┘
```

Two deliberate safety choices make this stable under write load:

- The cache is **soft** (not strict-capacity). With memtables charged into it, a hard cap would surface
  as write stalls/errors on *both* databases whenever either flushed. A soft limit is a target that usage
  can exceed.
- The WBM is **non-stalling**. Cross-database flush coupling never turns into a write stall; size the
  budget conservatively instead of relying on stalls for back-pressure.

### Index and filter blocks

The index and the Bloom filter of each table file are also in the block cache, so they count against the
budget. The cache is divided into up to 64 shards, and a block can stay only in the shard its key hashes to:
6.4 MiB per shard for a cache of 409 MiB. The memtable charge takes part of each shard, and that part cannot be
evicted.

The KV/locks store writes its table files with a **partitioned index and partitioned filters**. Each partition
is about 4 KiB, the size of a data block, and a small top level says which partition holds a key. A whole index
or filter of a 64 MiB file is one block of 0.5 to 1 MiB. When a block of that size does not stay in a full
shard, each point read loads it again. A partition that was evicted costs a read of a few kilobytes.

- The format is the same with sharing on or off.
- The top level of each file stays in the cache while the file is open. The partitions of level-0 files stay
  too. All other partitions can be evicted.
- As-of backup images and merged images have the same format, so a restored node gets it too.
- The format belongs to each file. A store written by an earlier version opens as before, and reads work with
  both kinds of file. An existing file changes when a compaction rewrites it.
- A file in the bottom level that no write overlaps is not rewritten, whatever its age. It keeps its whole
  index and filter. If point reads on such data are slow, make the shared cache larger.
- A point read that finds every block in the cache takes about 0.4 µs more in RocksDB than with a whole index
  and filter.
- The Raft WAL does not use partitions. Kommander sets the format of its files.

---

## 3. Turning it on

Sharing applies **only when both databases are RocksDB** — that is, both the storage backend and the WAL
storage are `rocksdb`. If either is `sqlite` or `memory`, there is nothing to share and the feature is a
no-op even if the flag is set.

### Server (command line)

| Flag | Default | Meaning |
|---|---|---|
| `--rocksdb-shared-memory` | off | Enable sharing (requires `--storage rocksdb` **and** `--wal-storage rocksdb`, a cache and a memtable budget). |
| `--storage-shared-cache-mb` | `0` | Total shared block-cache budget in MiB. The memtable sub-budget lives inside it. Must be above 0 with `--rocksdb-shared-memory`. |
| `--storage-shared-memtable-budget-mb` | `0` | Memtable sub-budget in MiB, cost-charged into the shared cache. Must be above 0 with `--rocksdb-shared-memory`, and ≤ the cache. |

`--storage-shared-cache-mb` and `--storage-shared-memtable-budget-mb` are the memory that any WAL and store of
a node share, not only RocksDB's (see the storage engines guide). They replace `--rocksdb-shared-memory-budget-mb`
and `--rocksdb-shared-memtable-budget-mb`, which still parse and apply when the new options are not set. Both
default to 0, so a node that passed only `--rocksdb-shared-memory` and relied on the former defaults of 320 and
128 now refuses to start until it names them: pass `--storage-shared-cache-mb 320 --storage-shared-memtable-budget-mb 128`
for the former behavior.

Example:

```sh
kahuna-server \
  --storage rocksdb --wal-storage rocksdb \
  --rocksdb-shared-memory \
  --storage-shared-cache-mb 512 \
  --storage-shared-memtable-budget-mb 128
```

### Embedded engine (in-process)

The same knobs exist on `EmbeddedKahunaOptions`:

```csharp
EmbeddedKahunaOptions options = new()
{
    Storage    = "rocksdb",
    WalStorage = "rocksdb",
    RocksDbSharedMemoryEnabled    = true,
    StorageSharedCacheMb          = 512,
    StorageSharedMemtableBudgetMb = 128,
    // ... the rest of your options
};

await using EmbeddedKahunaNode node = new(options);
```

With `RocksDbSharedMemoryEnabled = false` (the default), or with either storage not RocksDB, no bundle is
created and both databases open on their default per-database resources.

---

## 4. Sizing the budget

The **memtable sub-budget** bounds total memtable memory across *every column family of both databases*.
The WAL alone uses 10 column families; the backend uses 2. RocksDB's defaults are generous
(64 MiB × up to 3 buffers per CF on the backend, similar on the WAL), so the *potential* memtable memory
across all those CFs is far larger than any typical sub-budget. When you share a WBM, the sub-budget — not
the per-CF sizes — caps memtable memory; ordinary write bursts that would exceed it cause
more frequent cross-CF / cross-database flushing.

Practical guidance:

- **Total budget** ≥ the old 256 MiB backend cache plus headroom for the combined memtables. `320` was the
  default before it became the engine-neutral `--storage-shared-cache-mb`, and is a conservative start; raise
  it on nodes with memory to spare and hot read sets.
- **Memtable sub-budget** should leave room for both databases' write bursts. `128` was the default before
  it became the engine-neutral `--storage-shared-memtable-budget-mb`, and is a sound start. Too
  small ⇒ constant flushing (and write coupling between the two databases); too large ⇒ less memory
  reclaimed. It must be ≤ the total budget (Kahuna refuses to start otherwise).
- If write-path coupling ever becomes a problem, the safe fallback is to **share only the cache** (the
  larger, workload-agnostic win) and leave memtables per-database — but the current wiring shares both;
  reach for that fallback only if measurement shows coupling hurting the consensus path.

Before enabling it in production, compare, under a representative write load on both the WAL and the KV store:

- process RSS and the RocksDB cache/memtable usage counters (see §6) with sharing **off** vs **on**, to
  confirm the reduction; and
- Raft-commit / WAL-append latency with sharing **off** vs **on** under concurrent KV load, to confirm KV
  memory pressure does not stall the log.

That measurement is why the feature ships **off by default**.

---

## 5. Ownership and lifetime (for developers)

**The composition root owns the shared bundle. The databases only borrow it.**

- In **standalone / embedded** mode, `EmbeddedKahunaNode` creates the bundle (when enabled and both
  databases are RocksDB), injects the same instance into the WAL and the persistence backend, and disposes
  it **last** — after both databases are closed.
- In **cluster** mode, `Program.cs` creates the bundle, registers it as a singleton so the DI container
  disposes it after the Raft and Kahuna singletons that borrowed it, and passes it to both the WAL and the
  `KahunaManager` (which forwards it to the backend).

Neither the WAL nor the backend ever disposes the bundle. The native cache and WBM are reference-counted:
each open database holds its own reference, so disposing the bundle early does **not** free memory out from
under a live database (no use-after-free) — it is only a *budget-accounting* error, not a crash. Still,
always dispose it last.

The wiring is a nullable, optional constructor parameter end to end
(`RocksDbPersistenceBackend`, `KahunaManager`, `RocksDbWAL`). When it is `null`, every database follows its
byte-for-byte default open path — no shared cache, default buffers, default column-family options. That
null path is the default and must stay unchanged.

---

## 6. Observability

To confirm that both databases share one budget, watch these counters while either database writes:

| Signal | Meaning | When it moves |
|---|---|---|
| WBM memtable memory usage | Live memtable bytes tracked by the shared write-buffer manager. | Rises on **writes** from *either* database — the primary proof that the budget is shared. |
| Block-cache usage | Current block-cache occupancy. | Grows on **reads** (cached blocks) and via the WBM's cost-to-cache charge. Don't rely on it alone for a write-only workload. |

With sharing on, writing to **only** the KV/locks backend still raises the shared write-buffer manager's
memtable usage. That shows the backend's memtables are charged to the same budget as the WAL's, rather
than to a private per-database one.

---

## 7. Caveats

- **Both sides must be RocksDB.** With a SQLite or in-memory WAL or backend, there is nothing to share and
  the feature is a no-op; the flag is silently ignored in that configuration.
- **Workload coupling.** A shared WBM means a write burst on one database can trigger flushes affecting the
  other. This is acceptable and bounded, but it is the reason to measure the consensus path under load
  before enabling (see §4).
- **Never a strict-capacity cache.** With memtables charged into the cache, a hard cap would surface as
  write stalls on both databases. Kahuna always uses a soft cache and a non-stalling WBM here.
- **Opt-in and reversible.** Turn it off and restart, and both databases return to independent resources
  with no on-disk change.

---

*For the internals of how Kommander's WAL applies the shared bundle, see Kommander's own
`shared-rocksdb-memory-developer-guide.md`. For the WAL write and durability path, see the
[MVCC snapshot floor guide](mvcc-snapshot-floor-guide.md) and related WAL documentation.*
