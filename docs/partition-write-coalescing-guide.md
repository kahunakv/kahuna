# Kahuna partition write-coalescing guide

This guide explains how Kahuna turns many independent direct key/value writes into a small number of
Raft proposals, why that matters, and the invariants a maintainer must preserve. It is written for two
audiences:

- **Developers using Kahuna** who want to understand the latency/throughput trade-off of bulk writes
  and how to tune it.
- **Developers maintaining Kahuna** who need the write lifecycle, batching policy, and correctness
  invariants in one place.

---

## 1. Overview

A "direct write" is a persistent, non-transactional key/value mutation — a `TrySet` (including
conditional and no-revision variants), a `TryDelete`, or a `TryExtend`. Each such write must be
committed to the Raft log of the key's partition before it is acknowledged.

Committing each write on its own is expensive. Every proposal is a WAL append, a quorum round trip,
and — with WAL sync enabled — an `fsync`. A bulk operation that touches hundreds of keys, or hundreds
of clients writing the same partition at once, would otherwise pay that cost per key.

Kahuna avoids this with a **leader-local partition write aggregator**. Instead of proposing each
direct write immediately, the owning node collects writes bound for the same Raft partition and
proposes the collected log records in **one** `ReplicateEntries` call. Writes from different clients,
single-key calls, and bulk (`SetMany`/`DeleteMany`) calls all meet in the same partition queue, so
coalescing is *cross-request*, not limited to one API call.

Coalescing reduces proposal calls when writes overlap in the queue. Actual WAL sync counts and
latency depend on batch occupancy, Kommander group-commit settings and the device; the batch caps
alone do not imply a proportional throughput improvement.

**The scheduler is shared and heterogeneous.** The same per-partition scheduler also carries the
durable-intent 2PC records — the canonical transaction record's initialize/decision and each prepared
intent's prepare/resolve — so concurrent transactions' records to one partition coalesce into the same
proposal (cross-transaction batching). A batch is therefore a mix of log types for one partition: direct
`KeyValues` writes and durable `TransactionRecord`/`PreparedIntent` deltas ride one `ReplicateEntries`
call. Each submission carries its own ordered entries and its own completion adapter, so the scheduler
batches them without knowing their internals. The durable side is described in the reusable transaction
coordinator guide; this guide covers the shared scheduling mechanics.

Three things the scheduler deliberately does **not** carry:

- **Ephemeral writes** — they never use Raft; they apply in memory on the owning actor.
- **In-flight transactional staging** — a write under an open transaction stages an MVCC entry (a write
  intent) on its actor; it becomes an auto-committed record only when the transaction finalizes, and only
  then (for the durable-intent path) does it reach the scheduler.
- **Ephemeral 2PC commit/rollback** — the ephemeral subset of a transaction settles in memory on the owning
  actor (no Raft proposal at all), so it never reaches the scheduler. (The manual persistent
  `CommitLogs`/`RollbackLogs` ticket path has been retired: a persistent transaction finalizes through the
  durable-intent path, whose `TransactionRecord`/`PreparedIntent` deltas *do* ride the scheduler as
  auto-commit records — see the previous bullet.)

---

## 2. The write path, end to end

A single persistent set/delete/extend flows like this:

```
client → gRPC/REST/SDK
  → KahunaManager → KeyValuesManager        (routes to the key's partition leader)
  → KeyValueActor  (owns the key's in-memory state; single-threaded per shard)
       validate → resolve+fence partition → build proposal → serialize record
       → install ReplicationIntent → hand the envelope to the aggregator
  → PartitionWriteAggregator.TryEnqueue      (synchronous admission; reserve or reject)
  → PartitionWriteAggregatorActor (a "lane")  (queue, linger, batch selection)
       → one IRaft.ReplicateEntries(partition, [entries], autoCommit:true)   (off the mailbox)
  ← success → CompleteProposal back to the KeyValueActor → applies value, resolves caller
  ← failure → ReleaseProposal back to the KeyValueActor → clears intent, returns MustRetry
```

The flow above is the **direct-write** case (a `KeyValueProposalRequest` submission). A durable-intent
2PC record follows the same lane/batch/complete path but through a `DurableProposalSubmission`: its
completion waits for the ordered Raft consumer apply of the record/intent delta (it never applies the
delta itself — see below) and resolves the finalizer's task with that apply's prepare acknowledgement,
rather than routing `CompleteProposal` to a key actor. The batch executor issues one `ReplicateEntries`
proposal carrying whatever mix of entry types the selected submissions contributed.

The **owning `KeyValueActor` stages the write and installs the replication intent, but does not
perform the Raft call**. It serializes the committed record, hands a
lean envelope to the aggregator, and frees its mailbox. The aggregator performs the Raft round trip
off any actor mailbox and sends the outcome back as a control message.

`CreateProposal` (in `BaseHandler`) is the seam where a persistent write leaves the actor for the
aggregator. It resolves and fences the partition, allocates a proposal id, serializes the record,
installs the `ReplicationIntent`, stores the proposal in the actor's proposal dictionary, and calls
`TryEnqueue`. On synchronous rejection it unwinds the intent and proposal on the same mailbox and
returns `MustRetry`; on acceptance it bypasses the reply and lets completion resolve the caller later.

A non-transactional `SetMany`, and every `DeleteMany`, has no private batching path. They fan their
items out through the ordinary `TrySet`/`TryDelete` entry points launched together; the persistent
items then meet in the aggregator exactly like independent single-key writes.

A transactional `SetMany` stages every item or none, so it does not fan out per item. The items each
actor owns travel as one `TrySetMany` message, and the actor checks every item (its condition, a
foreign lock or intent, a committed head past the transaction's copy) before it stages any of them in
the same turn. A batch that spans several actors, or several partition leaders, runs a check round
everywhere first and a stage round only when every item passed. A refused item answers `NotSet`, a
conflicting item its transient type with the holder, and every item that passed answers
`NotApplied`; nothing is staged, and the caller resends the whole batch. Under optimistic locking a
foreign write that lands between the two rounds can refuse one actor's items after another actor
staged its own; the answers then show the staged items as `Set`, and the caller must roll back.
Under pessimistic locking the caller holds exclusive locks on every key, so the stage round sees what
the check round saw. Staged items reach the aggregator only at commit, through the durable-intent
path, as before.

---

## 3. Components

All types live in `Kahuna.Core/KeyValues/Writes/`.

- **`PartitionWriteAggregator`** — the facade owned by `KeyValuesManager`. It owns a fixed set of lane
  actors, a per-partition admission registry, and exposes the synchronous
  `TryEnqueue(envelope) → accepted | retryable-reject`. It selects a lane directly from the partition
  id (modulo lane count), so admission takes no mailbox hop and a rejection can be unwound
  immediately by the calling actor.

- **`PartitionWriteAggregatorActor`** (a "lane") — a single-threaded, reply-capable Nixie actor that
  owns the `PartitionWriteState` for each partition it serves. One lane may serve many partitions;
  because no lane awaits Raft, a slow partition never parks another partition owned by the same lane.

- **`PartitionWriteState`** — the pure, single-threaded FIFO state for one partition: the pending
  buffer, byte totals, the one-in-flight marker, batch selection, queue-age expiry, and the linger
  epoch. It contains no actors, timers, or Raft, so its ordering and batching logic is
  deterministic.

- **`IProposalSubmission`** — the neutral unit the scheduler queues, batches, and completes. Each
  submission carries its own ordered log entries, byte cost, flush-time staleness rule, and exactly-once
  completion adapter, so different producers share one per-partition proposal without the scheduler
  knowing their internals. A multi-entry submission is an atomic ordered bundle — its entries reach Raft
  in one proposal, in order, never split.

- **`KeyValueProposalRequest`** — the direct-write submission. It holds the resolved partition, the
  already-serialized log record and its byte length, the proposal id, the routed generation, the
  originating actor, the caller promise, and the enqueue tick — **not** the full proposal, which stays in
  the owning actor's dictionary until completion. Its completion routes `CompleteProposal`/`ReleaseProposal`
  back to that actor.

- **`DurableProposalSubmission`** — the durable-intent 2PC submission (a canonical record init/decision, a
  prepared-intent prepare, or a resolution). Its completion resolves the finalizer's task once the ordered
  consumer apply of its entries has run, with that apply's result; a rejected prepare is reported as a
  non-commit so the finalizer aborts. It re-fences the pre-decision record/prepare against the range map at
  dispatch — every fence it carries, one key per descriptor or hash space the group's keys were frozen
  through, each at that key's own generation — so a split/merge of any of them since freeze releases it
  retryably rather than appending to a retired partition.

  The completion **does not apply the delta**. The transaction-record and prepared-intent stores have one
  live writer: the per-partition consumer apply that Raft drives in log order, on the leader exactly as on
  a follower. A completion runs when the proposal is quorum-durable, which on the proposing node can be
  before the leader's own consumer has applied the entry (or the entries below it) and can also trail that
  apply by an arbitrary delay. An apply run from the completion is therefore not at the entry's log
  position: it can refuse a prepare against a competitor's intent the ordered stream has not yet removed,
  or re-install a prepare the ordered stream already settled and removed. Either forks the proposing node's
  state from its peers' — the mechanism behind an ex-leader alone rejecting a bundled commit its peers
  admitted right after a leadership handover. Instead the completion waits on the
  `DurableApplyResultLedger` for the consumer's result of each entry (identified by the log index the
  executor reports per entry), under one bound per submission (the proposal timeout). The wait is released
  the moment this node stops leading the partition — a stalled leader is stepped down within seconds and
  its apply may not advance until its device heals, while the new leader applies and judges the same
  quorum-durable entries — and a released or timed-out completion answers the producer as *unobserved*,
  which producers treat as an unresolved apply outcome and retry: the re-driven entries are idempotent in the log and
  the retry resolves the leader afresh. `kahuna.durable_tx.ordered_apply_waits_released_on_leadership_loss`
  and `kahuna.durable_tx.ordered_apply_wait_timeouts` count those; `kahuna.durable_tx.redundant_applies_skipped`
  counts the completions that took the ordered apply's result, which on a busy leader is nearly all of them.

- **`IPartitionBatchExecutor`** / `RaftPartitionBatchExecutor` — the one Raft round trip for a batch (one
  `ReplicateEntries` call carrying the batch's mixed entry types), behind an interface (replaceable in
  tests).

- **`IWriteCompletionRouter`** / `KeyValueActorCompletionRouter` — delivers each item's terminal
  outcome by sending the existing `CompleteProposal` / `ReleaseProposal` control request to the
  item's owning key actor.

- **`IWriteRangeFence`** / `RangeMapWriteFence` — re-checks a key-range write's routed generation
  against the live range map at flush time. A direct write probes its one key; a durable submission probes
  each `RangeFence` it carries and is stale as soon as any of them moved.

- **`PartitionAdmissionRegistry`** — per-partition item/byte reservation accounting: the facade
  reserves on admission, the lane releases as items complete or are released.

- **`PartitionWriteAggregatorMetrics`** — the `System.Diagnostics.Metrics` instruments.

---

## 4. Batching and flush policy

Each partition accumulates writes in a FIFO buffer. A partition's buffer flushes on the first of:

- the pending item count reaches the batch-items cap;
- the pending serialized bytes reach the batch-bytes cap;
- the **oldest** item's linger deadline elapses; or
- an in-flight batch completes and a buffer accumulated behind it, subject to the configured
  post-completion hold for sub-threshold batches.

The linger deadline is measured from the oldest queued item and is **not** reset by new arrivals, so
sustained traffic cannot postpone a flush forever. Linger is modelled by an *epoch* rather than a wall
clock: opening an empty buffer bumps the epoch, the lane arms a timer tagged with that epoch, and a
timer wake only flushes if its epoch is still current and no batch is in flight. A count/byte flush
therefore makes a later, stale timer harmless.

Batch selection walks the buffer in admission order up to the item and byte caps. If the first
item alone exceeds the byte cap, it is dispatched **alone** — the cap is a batching target, not a
value-size limit. A many-key request may span several batches; its per-item responses already allow
that, and no new atomicity promise is made.

**At most one batch is in flight per partition.** The Raft partition is itself the serialization
point, and Kommander otherwise reports/retries a concurrent proposal. *Different* partitions can have
Raft calls in flight and complete concurrently. Completion re-drives the buffer; a full batch dispatches
immediately,
while a sub-threshold batch can wait for `KeyValueWritePostCompletionHoldMs` (default 0).

---

## 5. Correctness invariants

A maintainer changing this subsystem must preserve all of these:

1. **The owning key actor stays authoritative.** Only that actor validates a write, installs or clears
   its replication intent, stores or removes its proposal, and applies the confirmed value. The
   aggregator owns queue state only.

2. **No mailbox awaits Raft.** A lane's message handler mutates queue state and returns. A detached
   task owns an immutable batch, calls the executor, catches every exception, and sends a completion
   control message back. Detached tasks never touch lane state.

3. **One in-flight batch per partition.** A later batch for a partition is not sent until its earlier
   batch has a terminal result.

4. **Partitions progress independently.** A partition being in flight or stalled does not stop another
   from flushing, even when both are owned by the same lane.

5. **One partition per batch; auto-commit only.** A batch contains only auto-commit records for a single
   partition, but those records may be **heterogeneous** — direct `KeyValues` writes and durable-intent
   `TransactionRecord`/`PreparedIntent` deltas coalesce into one proposal. What never enters a batch is a
   settlement that is not an auto-commit Raft record: the ephemeral subset of a transaction commits/rolls back
   in memory on the owning actor (no proposal), and a persistent transaction settles through the durable-intent
   canonical record (whose deltas do coalesce). The retired manual `CommitLogs`/`RollbackLogs` ticket path no
   longer exists.

6. **Every accepted item terminates exactly once** — a `CompleteProposal` after confirmed success, or
   a `ReleaseProposal` after a pre-dispatch rejection or a confirmed failure. Completion is delivered
   as a priority control message so a saturated inbox cannot strand it.

7. **The generation fence is checked twice, in the right domain.** A key-range write is fenced against
   the live range map both before its intent is installed (on the actor) and again at flush (on the
   lane); a stale item is released individually and does not fail its valid siblings. This is the
   Kahuna range-descriptor generation, checked in Kahuna — it is *not* passed to Kommander's physical
   `expectedGeneration`, which is a different namespace Kahuna does not synchronize from descriptors;
   that argument is always zero.

8. **Bounds are hard and reservations always release.** Admission and queue limits include items still
   waiting behind an in-flight batch. A limit rejection is retryable and reserves nothing. Every path
   that removes an item — success, transient failure, fence rejection, queue-age expiry, and shutdown
   drain — releases both the caller (complete/release) and the admission reservation.

9. **Queue age is bounded.** An item that waits longer than the configured maximum is released as
   `MustRetry` **before** dispatch (and swept even while a batch is in flight), so it can never be
   proposed after its replication-intent lease could have expired. The queue-delay bound is validated
   to stay comfortably below that lease.

10. **A caller cancellation cannot poison siblings.** Once admitted, an item is not removed from an
    in-flight batch and its caller token does not cancel the shared Raft call. The result is still
    applied or released so no actor state leaks.

11. **Success means local completion.** A caller is resolved only after its key actor processes
    `CompleteProposal`, preserving read-your-writes and background persistence.

12. **Leader change retries through normal routing.** The old leader does not forward staged
    proposals. Leadership loss, a moved partition, restore-in-progress, queue-full, and timeout are
    released as `MustRetry`; the client re-routes and re-stages on the new leader. Because the same
    `KeyValueMessage` records are replicated as for a single-key write, follower apply and cold
    restore reconstruct identical state.

13. **The keys of a submission are marked from its dispatch to its apply.** A follower can apply a
    committed entry, and show it to a watch, before the leader applies it. The lane therefore marks the
    keys of each submission in `UndeliveredKeys` before it hands the batch to Raft. The ordered apply of
    the leader takes the marks of a submission back when its last key-value entry is applied. A read, a
    staged write, a lock operation or a commit-time check of a marked key waits for the apply, and one of
    any other key does not (see the
    [leadership fencing guide](leadership-fencing-and-apply-fingerprint-guide.md)). Every entry that can
    change a readable value must reach Raft through this scheduler, or its keys have no mark. A
    submission that does not name its keys marks the partition. So does a batch that did not end as a
    plain success, until an entry of a batch that was dispatched after that is applied. The marks of a
    partition take 32 KiB on the node that proposes. The periodic maintenance gives them up when the
    partition had no batch since the pass before and nothing is marked, or when the node no longer hosts
    the partition.

    | Submission | Marks |
    |---|---|
    | Direct write | Its key. |
    | Prepared-intent delta (prepare, resolve, remove), one-phase bundle | The key of each intent in it. |
    | Transaction record | Nothing. A read, a staged write or a lock grant that meets the intent of an undecided transaction waits for the decision, and a commit-time check refuses. |
    | Materialization of a committed intent | Nothing. The intent answers for the key until its settlement. |
    | Completion receipt, progress tick, lock mutation | Nothing. |
    | Copied page of a range move, any other record | The whole partition. |

---

## 6. Configuration and tuning

The aggregator is tuned through `KahunaConfiguration` (exposed on the server CLI as `--kv-write-*`
options and on `EmbeddedKahunaOptions` for the embedded/standalone engine):

| Setting | Default | Meaning |
|---|---:|---|
| `KeyValueWriteLingerMs` | `1` | Delay from the oldest queued item before a partition batch is proposed. `0` dispatches an idle partition immediately (still batching work that accumulates behind an in-flight batch). |
| `KeyValueWritePostCompletionHoldMs` | `0` | Hold after each batch completion before the next sub-threshold batch may dispatch, so arrivals accumulate into a denser batch. A full batch always dispatches at once, and queue-age releases are unaffected. `0` re-dispatches on completion immediately. The hold applies after a completion only. A write to an idle partition waits for `KeyValueWriteLingerMs`, so set both to `0` to dispatch at once from idle. |
| `KeyValueWritePreciseWake` | `true` | Fire the aggregator's wakes (post-completion hold, linger, queue-age) from one dedicated timer thread instead of the timer queue. A kernel timed wait on a thread of its own returns within about a quarter of a millisecond, so the thread sleeps the whole milliseconds and spins only a sub-millisecond remainder. One thread per node, started on first use. `false` returns the wakes to the timer queue, which on Linux fires a millisecond-scale delay at the next kernel tick (see [Wake timer](#wake-timer)). On the command line the flag takes a value: `--kv-write-precise-wake false`. |
| `KeyValueWriteFillTargetTrigger` | `false` | Fill-or-time dispatch: a held or lingering partition buffer dispatches as soon as it reaches the learned fill target — the median size of that partition's recent timer-dispatched batches — instead of waiting out the hold. After eight consecutive fill-triggered dispatches the next batch waits for its timer again (a probe) so the target follows the load, and a probe more than twice the target discards the samples and relearns. A full batch still dispatches at once. |
| `KeyValueWriteMaxBatchItems` | `512` | Maximum log entries per Raft call. |
| `KeyValueWriteMaxBatchBytes` | `4 MiB` | Target serialized bytes per Raft call; an oversized single item dispatches alone. |
| `KeyValueWriteMaxQueuedItemsPerPartition` | `8192` | Maximum admitted items per partition, including those in flight. |
| `KeyValueWriteMaxQueuedBytesPerPartition` | `32 MiB` | Maximum admitted serialized bytes per partition. |
| `KeyValueWriteMaxQueueDelayMs` | `1000` | Maximum time an admitted ordinary write may wait before dispatch; on expiry it is released as `MustRetry`. A terminal-class submission (a durable decision, settle, materialization, recovery re-drive or lease renewal) is never released for age: its one producer waits for it and does not resend, so it dispatches however long it queued, and the age wake follows the oldest ordinary item. |
| `MaxKeyValueWriteAggregatorInboxSize` | `16384` | Ordinary-submission inbox bound per lane; control messages are exempt. |
| `PersistenceMaxUnflushedItems` | `1000000` | Persistence back-pressure: ordinary writes are refused (`MustRetry`) while this node holds more committed-but-unflushed writes than this (background writer inbox plus dirty queues). Terminal work is exempt. `0` disables. |
| `PersistenceMaxUnflushedBytes` | `512 MiB` | Byte counterpart, over the value bytes queued for the background flush (dirty queues exactly, inbox estimated from the recent average value size). `0` disables. |
| `PersistenceWriteStallWarnMs` | `500` | Durable-write stall log threshold: a store write the background writer has handed to the persistence backend and not yet had answered is logged once it is this old (reminders every 10 s while it stays in flight) and again when it completes, success or failure, with its duration. `0` disables the log lines; the stall gauge and the store-write histogram are always published. |

The number of lanes is derived from the key/value worker count; there is no separate knob, because
lane count does not limit Raft concurrency (detached work is per partition).

Validation normalizes non-positive capacities to their defaults, clamps a negative linger or
post-completion hold to zero (and both down to the queue-delay bound), clamps the batch limits so a
batch can never select more than a partition may hold, and **rejects** a queue-delay that is not
comfortably below the write-intent lease.

### Persistence back-pressure

The admission caps above bound what the aggregator holds *before* Raft. What a replica holds *after*
Raft — every committed write, value included, until the background flush lands it — had no bound: a
flusher slower than ingest (a maintenance task hogging the writer, a slow volume) let that population
grow at the ingest rate until the heap limit killed the replica, on followers first, because they
apply everything and serve nothing that would slow the leader down. `PersistenceMaxUnflushedItems` /
`PersistenceMaxUnflushedBytes` close that gap: before admitting an ordinary write the aggregator asks
the node's `PersistenceBacklogMonitor` whether the unflushed backlog is over budget and, if so, refuses
retryably. Followers cannot refuse a Raft apply, but they run the same flusher over the same stream as
the leader, so gating the leader's ingest on its own backlog bounds theirs too. Terminal submissions
bypass the gate for the same reason they have reserve headroom: they finish transactions that already
hold resources.

### Choosing linger

`LingerMs = 0` is the low-latency escape hatch: an uncontended single write dispatches immediately, so
the aggregator adds an extra actor hop but no wait. A small positive linger (the default `1`) lets
concurrent same-partition writes accumulate before dispatch, which is where the fsync/round-trip
saving comes from. There is no benefit to a large linger unless writes arrive faster than the disk can
flush; a rising queue-delay with batch sizes near one usually indicates a routing, leader, or
partition-health problem rather than a linger that is too short.

The linger and the post-completion hold are separate waits. The hold delays the batch that follows a
completion. The linger delays a write that opens an empty buffer while no batch is in flight. With a
hold of `0` and a linger of `1`, a completion re-dispatches at once, but each write to an idle partition
still waits 1 ms. Set `KeyValueWriteLingerMs = 0` and `KeyValueWritePostCompletionHoldMs = 0` together
to dispatch at once from idle.

### Choosing the post-completion hold

Under sustained load the linger stops mattering: a completed batch immediately re-dispatches whatever
queued behind it, so every batch carries only what arrived during the previous Raft round and the
linger window never elapses. When each Raft round has a large fixed cost per batch, that pins the
partition at a low entries-per-second ceiling. A small post-completion hold (a few milliseconds,
comparable to the round time) lets the buffer grow past one round's arrivals before the next
dispatch, which raises entries per batch at the cost of up to the hold in extra write latency. The
hold never delays a full batch and never extends the queue-age release deadline. Keep it `0` unless a
measured workload shows batch sizes pinned well below the caps at a saturated round rate.

`kahuna.kv.write.cycle_stage` (below) shows the `hold` and `wake_late` stages of every cycle. Choose the
hold against the two stages together.

### Wake timer

The linger, hold and queue-age wakes fire from one dedicated timer thread per node
(`KeyValueWritePreciseWake`, default `true`). The thread uses a kernel timed wait, which returns within
about a quarter of a millisecond of its deadline, so a 1 ms hold lasts about 1 ms.

Windows binds a kernel timed wait to its timer tick, which is 15.6 ms by default. On Windows the thread
therefore asks for a 1 ms timer resolution (`timeBeginPeriod`) when it starts, at the first wake, and
releases it when the node stops. The request is for the whole process, and for the whole system before
Windows 10 version 2004: the other timed waits of an application that embeds a node get finer too, and the
machine can use a little more power. To keep the default resolution, set `KeyValueWritePreciseWake = false`
and `KeyValueWriteLingerMs = 0`. With the precise wake off and a linger above 0, a write to an idle
partition waits up to one tick.

Windows 11 can ignore that request. Under its default power-throttling policy, a process that shows no
window stops getting the resolution it asked for a few seconds after it asked, and every wake goes back
to the 15.6 ms tick. A server shows no window, so without more the 1 ms linger costs about 15 ms on every
persistent write: `kahuna.kv.write.wake_lateness` reads about 14 ms and `kahuna.kv.write.queue_age`
about 15 ms. While the thread runs, the process therefore opts out of the timer-resolution part of power
throttling (`PROCESS_POWER_THROTTLING_IGNORE_TIMER_RESOLUTION`), and the process gets its previous policy
back when the last node in it stops. Only that part of the policy changes: execution-speed throttling
(EcoQoS) stays as the host set it. A host that has already set the timer-resolution policy itself keeps its
own choice.

`KeyValueWritePreciseWake = false` arms each wake on the .NET timer queue (`Task.Delay`). The timer queue
measures a delay with `Environment.TickCount64`. On Linux that clock is `CLOCK_MONOTONIC_COARSE`, which
advances once per kernel tick: 4 ms on a kernel built with `CONFIG_HZ=250` (the Debian and Ubuntu
default), 1 ms with `CONFIG_HZ=1000`. A delay shorter than one tick fires at the next tick. A held cycle
starts at the wake of the cycle before it, which is on a tick, so a Raft round plus a hold that together
are shorter than one tick last one whole tick. On a 250 Hz kernel, with a 0.3 ms round:

| Hold | Timer queue: cycle, `wake_late` | Dedicated timer: cycle |
|---:|---|---|
| 1 ms | 4.0 ms, 2.7 ms | round + 1 ms + about 0.3 ms |
| 2 ms | 4.0 ms, 1.7 ms | round + 2 ms + about 0.3 ms |

The same applies to the linger: a write to an idle partition with a 1 ms linger waits up to 4 ms on the
timer queue of a 250 Hz kernel. The lateness changes with the kernel, so a hold or a linger that was
tuned on the timer queue does not carry to another kernel. A hold that was tuned on the timer queue was
longer than its configured value; tune it again on the dedicated timer.

The dedicated timer makes more Raft rounds per second than a tick-bound timer queue did at the same
settings, because each cycle is shorter. Each round has a fixed CPU cost, and a host process that runs
the .NET garbage collector in its dynamic adaptation mode can collect more often when the rounds are
more frequent. Compare `kahuna.kv.write.batches` per second and the collection rate before and after a
change of the timer or of the hold.

### Fill-or-time

With a hold, a sub-threshold buffer waits for the hold's end even when it is already as dense as the hold
ever makes it. `KeyValueWriteFillTargetTrigger` lets it go early: each partition learns a fill target as
the median size (in submissions) of its last sixteen timer-dispatched batches, and an arrival that brings
the buffer up to that target dispatches it at once, like a full batch. A target can only be learned from
batches that waited for their timer, so a run of fill-triggered dispatches would freeze it at a stale
value — a target learned under light load would pin a later heavy load to tiny batches. Two rules keep it
current: after eight consecutive fill-triggered dispatches the next batch waits for its timer again and is
sampled (a probe), and a probe more than twice the current target discards the window, which falls back
to the plain hold until eight new samples exist. Under a steady load the target settles a little below the
hold's natural batch size (the timer-dispatched samples are the batches that did not reach it), so expect
somewhat thinner batches in exchange for a shorter wait; `kahuna.kv.write.fill_target` against
`kahuna.kv.write.batch_submissions` shows the gap, and `kahuna.kv.write.cycle_trigger` shows how many
cycles the target (`submit`) rather than the timer (`wake`) dispatched.

### Key layout

Coalescing is per partition. Keys in one hash key-space route to a single partition, so a bulk insert
whose rows share a key-space collapses into as few batches as the caps allow. Keys spread across many
key-spaces spread across partitions and coalesce less. If you control the schema, grouping a logical
batch under one key-space maximizes the win.

---

## 7. Observability

Instruments are published on the `Kahuna` meter with low-cardinality tags only (a bounded reason or
outcome string — never a key, partition id, or transaction id):

- **Counters** — admitted writes; rejections (tagged `queue_full` / `stopping` / `fence_stale` /
  `range_quiesced` / `queue_expired` / `unflushed_backlog`); dispatched batches; dispatched log
  entries; batch outcomes (`success` / `transient` / `permanent`). A `range_quiesced` release is a
  submission that would have added state to a key range whose data is being moved to another
  partition (a prepare, a one-phase bundle, a record initialization, or a direct write that waited in
  the aggregator while the quiesce arrived); it is released retryably, and the move's decisions and
  settlement are never released for it. The coordinator of a released prepare, bundle or record
  initialization aborts the transaction, because the move waits for its claimed intents.
- **Histograms** — entries per batch, serialized bytes per batch, oldest-item queue age, and Raft-call
  duration (`kahuna.kv.write.raft_duration`, measured on the high-resolution `Stopwatch` clock: a
  coarse tick clock under-read the few-millisecond rounds a post-completion hold produces by 4–5×).
- **Cycle accounting** — `kahuna.kv.write.cycle_stage` splits each partition's dispatch-to-dispatch cycle
  into consecutive stages, tagged `stage`: `raft` (the round trip), `completion_mailbox` (Raft return to the
  lane's completion turn), `completion_turn` (completing the batch's submissions), `hold` (the requested
  post-completion hold), `arrival_wait` (the buffer was empty — the cycle waited for work), `wake_late`
  (the timer firing after its deadline, plus the linger when a linger wake dispatched), `wake_mailbox`
  (timer to wake turn) and `dispatch` (select, fence check, entry assembly). Their means sum to the
  `cycle` series, whose mean is close to `1000 / batches per second`. Cycles whose batch overlapped a
  later dispatch, or whose partition went idle, are not recorded. `kahuna.kv.write.cycle_trigger` counts
  closed cycles by what dispatched the next batch (`completion` / `wake` / `submit`),
  `kahuna.kv.write.wake_lateness` records how late each wake fired against its requested delay (tagged
  `timer` = `delay` for the timer queue / `precise` for the dedicated timer thread, and `deadline` =
  `flush` / `age`), `kahuna.kv.write.completion_delay` is the Raft-return-to-end-of-completion tail,
  `kahuna.kv.write.batch_submissions` is the batch fill against `KeyValueWriteMaxBatchItems` (which counts
  submissions; `batch_items` counts their entries), and `kahuna.kv.write.fill_target` is the fill-or-time
  target a partition learned, recorded whenever it changes.
- **Observable gauges** — queued items, queued serialized bytes, and in-flight partitions; and, from the
  persistence side, `kahuna.persistence.unflushed_items` (writer inbox plus dirty queues),
  `kahuna.persistence.unflushed_bytes` (the dirty queues' exact value bytes plus the inbox sized at
  the writer's recent average value size — under load the inbox is where the backlog sits) and
  `kahuna.persistence.writer_inbox_items`. A rising `unflushed_items` with `unflushed_backlog`
  rejections is the flusher falling behind ingest — look at the prune and flush instruments before
  raising the budget. `kahuna.persistence.unflushed_budget_fraction` is the backlog against the
  tighter budget (items ÷ `PersistenceMaxUnflushedItems` or bytes ÷ `PersistenceMaxUnflushedBytes`,
  whichever is larger; alert at 0.75) and `kahuna.persistence.backlog_gate_closed` is 1 while the
  gate is refusing ordinary writes.
- **Durable-write stall signal** — the backlog gauges rise whenever the writer is behind, whatever the
  cause; two series say whether the *device* is the cause. `kahuna.persistence.oldest_inflight_write_age_ms`
  is the age of the store write handed to the backend and not yet answered (0 while idle): it rises only
  while the backend is not answering, so a device pause reads as a gauge climbing to the pause length while
  the healthy nodes' stay flat. `kahuna.persistence.store_write_duration` is a histogram over every store
  write, success or failure (tagged `kind` = `key_values` / `locks` / `floors` and `result` = `ok` /
  `failed` / `threw`), so a hung write shows as its max rather than as a silence in the success-only debug
  lines. The Raft WAL publishes the same pair per partition from Kommander:
  `raft.wal.oldest_pending_write_age_ms` and `raft.wal.write_duration_ms`. `PersistenceWriteStallWarnMs`
  (and Kommander's `WalStallWarnThreshold`) turn the crossing into log lines.

The backlog monitor also samples itself every five seconds and writes to the log: a
**warning** when the backlog crosses 75% of a budget, a **warning** when back-pressure
engages ("Persistence back-pressure engaged", a budget exceeded, ordinary writes refused
retryably), a reminder every ten minutes while either condition holds, and an information line when
it clears. Hysteresis keeps a backlog saw-toothing around the line from raising and clearing every
sample: once raised, the warning clears only below 60% of the budget.

The primary effectiveness signal is **dispatched entries ÷ dispatched batches**. Under a coalescing
burst it should approach the configured batch cap; a value near one means writes are arriving too
slowly to batch, or are spread across too many partitions.

---

`kahuna.kv.write.stage_entries{stage}` counts log entries dispatched by their producing stage, alongside
the cycle and submission metrics above. With `DurableMaterializeOnResolve` (the default; server option
`--durable-materialize-on-resolve`) there are no materialization entries: settlement installs the
committed values at apply instead. See the
[durable settlement guide](durable-settlement-guide.md) for semantics and upgrade ordering.

`kahuna.kv.write.settle_runs` records one sample for each dispatched batch that carries a settle: the
number of groups of settle submissions that are adjacent in the batch. With
`DurableMergeAdjacentSettles` (server option `--durable-merge-adjacent-settles true`), the lane puts each
such group into one log entry at dispatch, and `kahuna.kv.write.settles_merged` counts the settles that a
merged entry carried. The [durable settlement guide](durable-settlement-guide.md) describes the merged
entry. The [benchmarking guide](benchmarking-guide.md#33-the-log-cost-of-a-durable-commit) shows how to
read the entries, the settle runs and the apply time of each commit.

## 8. Failure and lifecycle behavior

- **Transient Raft failure** (leadership churn, a moved partition, proposal timeout, queue full,
  restore in progress) releases every item in the batch as `MustRetry`; the caller retries.
- **Permanent/structural failure** releases as a terminal error.
- **Backpressure**: `TryEnqueue` rejects synchronously in two cases — the partition's queued item/byte
  bound is full, or the lane's inbox is saturated (the lane's fire-and-forget `TrySend` returns false).
  Either way the reservation is released, the calling actor unwinds its just-installed intent, and it
  returns `MustRetry`. Nothing is left pinned.
- **Shutdown**: disposal drains the aggregator observably *before* the lane actor system or Raft is torn
  down. New admissions are rejected, each lane releases its still-pending (not yet dispatched) items as
  `MustRetry` (delivered as a priority control stop a saturated inbox cannot reject), and the drain then
  **awaits** every already-issued batch settling its Raft round trip — so no in-flight completion is dropped
  on a disposed lane. No accepted caller is silently abandoned. The Raft replication callbacks stay attached
  through this drain: a durable entry's completion waits on the apply ledger for the ordered consumer apply,
  which only `OnReplicationReceived` delivers, so detaching the callbacks first would park every completion
  that was in flight at dispose until the drain deadline. Once the drain returns and the callbacks are
  detached, the ledger releases any completion still parked (`ReleaseAllForShutdown`), because the leader
  completes a proposer's reply before it runs that entry's consumer apply and no apply can arrive after the
  detach.

A released write returns `MustRetry` — never a false success and never a silently dropped write. Retrying on
`MustRetry` is **at-least-once**: a released write may in fact have committed (a timeout or an exception around
the round trip does not prove otherwise), and a non-transactional set/delete is *not* idempotent — a retry
bumps the revision again. Callers that need exactly-once must use a transaction or an idempotency key; the
aggregator does not provide exactly-once application on its own.

---

## 9. Maintaining and extending

- The batching and one-in-flight logic lives in the **pure** `PartitionWriteState`; prefer changing it
  there, where it is deterministically testable without actors or timers.
- The Raft round trip is behind `IPartitionBatchExecutor` and completion behind
  `IWriteCompletionRouter`; both are replaceable, so the lane can be exercised with a recording
  executor that counts and gates calls and selects statuses. The manager can be constructed with a
  test decorator over the real executor, letting the real public write entry points be driven while
  the aggregator's Raft calls are observed and gated.
- The fence is behind `IWriteRangeFence`, so the lane can be tested without a live range map.
- If you add a new direct-write kind, route it through `CreateProposal` so it stages an intent,
  serializes one record, and enqueues like set/delete/extend — do not add a second direct Raft path.
  The serializer that builds the committed record is shared; keep it byte-identical to what a
  single-key write produces so followers and cold restore reconstruct the same state.
- To put a **new producer** on the shared scheduler, implement `IProposalSubmission` (ordered entries,
  byte cost, `IsStale`, exactly-once `Complete`/`Release`) and enqueue it — that is how durable-intent
  2PC records already coalesce with direct writes. A submission's completion must apply its effect and
  resolve its caller exactly once, and every entry it carries must be auto-commit for the same partition.
  `ChangedKeyCount` and `ChangedKey` name the keys whose operations wait for the apply of the entries.
  The default names none and marks the whole partition, which is correct and slow. Return zero only when
  an operation that is answered before the apply of the entries is as correct as one that is answered
  after it.
- `kahuna.kv.read.undelivered_key` counts the reads that kept the wait for the apply, and
  `kahuna.kv.mutation.undelivered_key` the staged writes, lock operations and commit-time checks. A count
  close to the number of operations means that a producer with unknown keys is in the write stream, or
  that a batch ended with an unknown outcome and nothing was written to the partition since.
- **Heterogeneous coalescing across auto-commit log types is supported and used** (direct `KeyValues`
  writes + durable `TransactionRecord`/`PreparedIntent` deltas). What remains out of scope is merging
  **manual (non-auto-commit) 2PC tickets**: those need independent commit/rollback outcomes, so coupling
  them into a shared auto-commit batch would be a correctness violation.
