# Transaction reads and locks

Kahuna has two distinct read paths: latest reads under a transaction identity, and historical reads
at a fixed `ReadTimestamp`. MVCC does not make every transaction a single historical snapshot.
This guide describes their visibility and conflict rules, including the deferred-settlement window.
For finalization and retries, see the [coordinator guide](reusable-transaction-coordinator-guide.md)
and [transaction lifecycle](transaction-lifecycle-guide.md).

## Latest transactional reads

A first transactional `GET` or `EXISTS` with no read timestamp records an MVCC observation **per key**.
It pins a committed value or absence, including a committed prepared intent that has not yet settled.
An undecided durable intent requires decision resolution before the read can choose its base.
The routed path can consult the intent's anchor leader when the canonical decision is not local;
an unresolved decision is retryable rather than permission to serve an older value.

The transaction reads its own staged value or tombstone. Otherwise, if the committed revision moves
past its pin, a follow-up point read or write can answer `Aborted` immediately. This check uses the
whole transaction HLC identity, including a nonzero logical counter. It also detects an observed
absence followed by another transaction creating the key. Commit still validates the registered
read dependencies; early detection does not replace final validation.

An observed absence records the revision of the entry that the read found absent: a tombstone, or a
value whose time to live had elapsed. A key with no entry records -1, and so does a read whose answer
did not carry the revision, for example from a peer on an older build. A point lock grant records the
same revision for an absent key. The staged-base fence and the one-phase commit gate compare an absent
base with the key's committed head, which is the last transactional commit of the key. That head keeps
no expiry, and a non-transactional write does not move it, so a key can be absent while its head is a
value. A value head at or below the recorded revision is a write that the absence came after, and the
insert commits. A value head above it was committed after the read, and the commit aborts with
`StagedBaseMoved`. Two absent observations of one key agree, and the lower revision is kept. The
external answers of an absent read keep revision 0; a forwarded read carries the revision in its own
field.

For example, with optimistic locking:

```text
A: GET k       -> revision 7 (pinned)
B: SET k; COMMIT -> revision 8
A: GET k       -> Aborted
```

Reading `x` and then `y` for the first time can observe commits from different moments. The pins are
not a shared read timestamp. Transactional scans also record observations, but callers must not
infer predicate stability from per-key pins alone: range locking and finalize validation govern
scan dependencies.

### Read floor

A transaction started with `KeyValueTransactionOptions.ReadFloor` holds its registered latest reads to one
point in time. A read of a new key is answered only when every key that the transaction read before still
has the revision it read. Otherwise the read answers `Aborted`, and so does every later read of the
transaction. The option is experimental, and it exists for embedded callers.

One node holds the floor at a time, because the floor is a tick of one clock:

- When one other node leads the coordinator partition and the key, that node answers the whole read and
  holds the floor. It knows since when each of its keys has its revision, so most reads need no check of the
  earlier keys. The node of the transaction keeps the list of the keys and their revisions.
- The first read that this owner does not judge moves the floor to the node of the transaction. That node
  checks its whole list together with the new key, and holds the floor until the transaction ends. The floor
  does not move back.
- An owner that has no state for the transaction says so, for example after a restart. A node of an older
  version answers the same way. The floor then moves as in the previous case.

The owner drops its state when the session ends on it. A sweep removes a state that nobody used for ten
minutes.

## Committed intents and newer heads

A canonical commit makes a prepared value visible before background settlement installs it in the
backend. A committed delete is absent, including for conditional writes such as `SET ... NX`.
A subsequent direct mutation can move the committed head beyond that lingering intent. Latest point
reads and scans then use the **strictly newer revision**, including a newer delete or expired value;
the old intent must not resurrect the key. The same rule applies after a persistent cache miss.

Equality alone does not prove an intent is materialized. `EXTEND` keeps the revision while changing
expiry, so an equal-revision intent can remain authoritative. `SET` and `DELETE` advance the revision.
Historical reads select according to commit time, so an older intent may still be visible at a
snapshot between commits. See [durable settlement](durable-settlement-guide.md) for the log encodings.

## Fixed-timestamp reads

A nonzero `ReadTimestamp` selects the revision committed at or before that HLC through the as-of
history path, rather than creating a latest-read MVCC pin. A snapshot before an intent's commit HLC
uses the earlier committed state; at or after it, the intent's canonical decision determines visibility.
A live writer whose commit timestamp is fixed at or before the snapshot causes a safe-time wait, even
when another committed intent could otherwise answer the read. The timestamp is fixed once the writer is
prepared (the intent carries it), and once the writer's commit probe claimed the intent (the coordinator
froze it; the actor does not know it yet). Both waits last the commit's own latency.

A writer that is still open does not make the read wait. A write staged above the snapshot, or a lock
planted above it, commits above it, whatever the writer's transaction id. A write staged at or below the
snapshot, or a lock planted at or below it, is stepped over: the read records its timestamp as the
intent's *commit floor* and serves the committed head, and the writer's commit is minted strictly above
the floor. The durable commit probe claims the intent (no later read pushes it) and reports the floor; a
floor at or above the commit timestamp the coordinator already froze sends the commit back for a fresh
freeze above it, before anything durable is proposed. The manual (ephemeral) prepare re-stamps the staged
write above the floor. So a read asked again at the same snapshot answers the same head, and a writer
that holds a staged row open for seconds no longer holds every snapshot scan of its table for as long.

The remaining wait is a poll: the read re-asks the key or page with sleeps that double up to 50 ms, so it
is served within that of the intent clearing, and a scan page that still answers transient at the scan
page retry budget fails the scan instead of spinning.

Clock and flush fences prevent answering from incomplete history. Persisted-history fallback can
answer `MustRetry` while relevant committed revisions are unflushed. Reads more than 5 seconds ahead
of the serving node's HLC skip the clock fence and can change as later commits land within that future
snapshot. TTL filtering uses the current read time; a fixed timestamp does not freeze expiration.
History suppression (`SetNoRevision`) and reclaimed revisions also limit historical reads.

A [snapshot hold](mvcc-snapshot-floor-guide.md) protects retained history; it does not turn a caller's
arbitrary timestamp into a safe cluster cut or recreate already-pruned history.

## Statement reads

A fixed-timestamp read inside a transaction has two shapes, selected by the `readMode` parameter of
the point read, the batched probe, the range page, the streamed scan and the batched range probe.

`KeyValueReadMode.Default` is the shape described above. A default point read or probe at a timestamp
serves the committed state at that timestamp and does not show the transaction's own staged writes.
A default scan at a timestamp shows the transaction's own staged writes, serves a key the transaction
read before from its pin, and answers `Aborted` when the committed head moved past that pin.

`KeyValueReadMode.StatementSnapshot` gives each statement of a transaction one consistent view at one
timestamp, which the caller mints once per statement:

- The transaction's own staged writes are visible on every path: a staged value is served, a staged
  tombstone reads as absent, and a key the transaction staged but never committed appears in a scan.
- Every other key answers with the committed state at the timestamp, under the fixed-timestamp rules
  above: the safe-time wait behind a foreign write intent, the history read, and the fail-closed
  `MustRetry` answers.
- A pin an earlier read left on a key is neither served nor checked, and the read leaves no pin behind.
  A later statement at a later timestamp sees later commits and is never aborted for a pin. The pins
  themselves are untouched, so a default latest read of the same key still answers `Aborted` when the
  head moved past its pin.
- A registered statement read records the revision it served into the read set, as a latest read does,
  so an optimistic commit is refused when another transaction committed the key after the read. A key
  the transaction itself wrote is validated as a write and never enters the read set. Two registered
  statement reads of one key that served different revisions make the read set unstable, and the commit
  is refused, as for latest reads. A registered default fixed-timestamp read records nothing.

A statement read without a read timestamp is `InvalidInput` on every path. Outside a transaction the
mode changes nothing. The mode travels on the gRPC and REST requests and on the inter-node forward; a
node that predates the field serves the default shape, so a consumer must know that every node carries
the field before it relies on the mode.

## Transaction locks

These are key/value transaction locks, separate from the
[distributed lock subsystem](../Kahuna.Core/Locks/README.md). They are leader-local actor state,
not replicated lease records. Quorum-confirmed admission fences stale leaders, but leadership loss
purges staging and locks. Locks reduce contention; validation and staging-continuity checks remain
necessary for correctness after a leader change.

A point-lock grant first converges the committed base, including a decided but unsettled predecessor
and a parked committed head. Re-acquiring a same-owner point lock follows the same rule. The grant's
base becomes a coordinator read dependency, so losing exclusion cannot authorize a stale computation.
An unresolved predecessor requires a retry/wait; a live foreign lock can answer `AlreadyLocked`.

Range-lock compatibility for overlapping ranges owned by different transactions is:

| Requested / held | Shared | Exclusive | WriteFence |
|---|---|---|---|
| Shared | compatible | conflict | compatible |
| Exclusive | conflict | conflict | conflict |
| WriteFence | compatible | conflict | conflict |

`Shared` and `Exclusive` acquisition also check covered foreign write intents. An undecided live
writer blocks acquisition; an in-flight direct replication or unresolved durable decision requires
waiting. A **decided** intent is different:

- `Shared` can be granted without waiting for background settlement; reads resolve the decision.
- `Exclusive` waits for predecessor intent slots to clear. The acquire loop helps settle the named
  decided keys and retries, reporting at most 4,096 blocking keys per response.
- `WriteFence`, used by split/merge quiesce, skips the per-key intent probe and places no per-key
  intents. It prevents new writes through the write-path range check while allowing Shared readers.

The session's renewal sweep re-acquires range locks through current routing, with bounded concurrency
and a deadline. Renewal is best-effort: failures, scheduling delays and failover can leave gaps.
It continues through finalize drain until cleanup owns the lock set, and stops after session loss
or the reap deadline. Cleanup closes renewal admission and waits for renewals already in flight
before it releases any lock, so a renewal queued before commit or rollback cannot plant the lock
again afterwards. Durable prepares and the canonical decision, once replicated, are recovered
separately from these in-memory locks.

## Writes that wait for their key

A transactional write can meet a key that another transaction holds. By default the write is refused at once, and the
caller sends it again after a pause. A batched set or a batched delete can wait on the server instead. The items carry
the wait:

| Field | Meaning |
|---|---|
| `IntentWaitMs` | Most milliseconds the batch may wait for this key. Zero: no wait. |
| `IntentWaitHoldsLocks` | The transaction already holds a write intent or a lock on some key. |

The server cuts a larger limit to `MaxIntentWaitMs` (1,000 ms by default), which also caps the waits of reads. The wait
needs a transaction id. A write outside a transaction ignores the fields.

### Reasons to wait

A write waits for a refusal that ends without a change of the write itself:

- A live write intent or point lock of another transaction.
- A commit of the key that still replicates, or a prepared transaction that is not decided.
- A prefix lock or a range lock of another transaction that covers the key.
- An older reader of the key, for a write with `YieldToOlderReaders`.

Every other refusal is answered at once. Examples are a failed condition (`NotSet`), a transaction that can no longer
commit (`Aborted`), and a range that a split or a merge has closed.

### Answers

- When the key is free, the server runs the write again and answers its result. The conditions of the write are
  compared at that time. A write that compares a revision gets `NotSet` when the holder committed a new one.
- When the limit passes, the answer is the refusal that the write gets without a wait, with the holder of that moment.
- When the leader of the key changes during the wait, the answer is `MustRetry` without a holder. The caller sends the
  write again, and it goes to the new leader.

### Batches

- A batched set waits only while none of its items is staged. It waits for one refused key at a time. Then it runs the
  whole batch again.
- The items of a batched delete are independent. The items that are not refused are staged at once, and only the
  refused ones run again. A delete that waits after another item was staged counts as one that holds locks.

### Order

The leader of a key serves the waiting writes of that key in the order in which they arrived. It wakes one of them at a
time. The next one runs when the first one released the key, or 20 ms after a wake that no write followed. A new write
that finds the key free takes it and does not queue. A write that reached its limit goes to the end of the queue when
the caller sends it again.

The [lock requests that wait for the key](#lock-requests-that-wait-for-their-key) stand in the same queue.

### Deadlocks

Two transactions can each hold a key that the other one wants. A transaction that holds locks therefore does not wait
for an older one: it is refused at once and must roll back or release what it holds. An older transaction can wait for
a younger one. A holder that only decides or settles waits for nobody, so every transaction can wait for it.

The server does not know the other keys of a transaction, so the caller must set `IntentWaitHoldsLocks` correctly. With a
wrong `false`, two transactions can wait for each other until the limit.

### Cancellation and the end of the transaction

A waiting write has nothing staged. The leader of the key holds only a check of the key, and the node that started the
write stages it after the check passed. A caller that cancels during the wait therefore leaves no staged write. The
check stays on the leader until the key is free or the limit passes.

A commit or a rollback waits for the registered operations of its transaction, so it waits for a waiting write too, at
most for the limit.

### Settings and metrics

| Setting | Default | Meaning |
|---|---|---|
| `MaxIntentWaitMs` | 1,000 | Cap of every wait. Zero turns the waits of reads, writes and lock requests off. |
| `MaxParkedWritesPerKey` | 64 | Most writes and lock requests, together, that wait on one key. |
| `MaxParkedWritesPerActor` | 4,096 | Most writes and lock requests, together, that wait on one key-value actor. |

A write over a bound does not wait and gets its refusal.

| Metric | Meaning |
|---|---|
| `kahuna.kv.write_wait.parked` | Checks that were parked. A check that runs and waits again counts again. |
| `kahuna.kv.write_wait.waiting` | Checks that wait now. It returns to zero when the load stops. |
| `kahuna.kv.write_wait.exits` | Ends of the waits, in the tag `exit`: `free`, `refused`, `limit`, `bound`, `wait_die`, `moved`. |
| `kahuna.kv.write_wait.duration` | Time from the park of a check to its answer, in milliseconds. |

`refused` is a final answer, such as `NotSet`. `wait_die` is a transaction that holds locks and met an older holder.
`moved` is a check whose node no longer leads the key.

## Lock requests that wait for their key

A range lock request answers `AlreadyLocked` at once when another transaction holds the range. A `Shared` or `Exclusive`
request on one key, with equal inclusive bounds, can wait on the server instead. The request carries the wait:

| gRPC field | REST field | Meaning |
|---|---|---|
| `IntentWaitMs` | `intentWaitMs` | Most milliseconds the request may wait. Zero: no wait. |
| `IntentWaitHoldsLocks` | `intentWaitHoldsLocks` | The transaction already holds a write intent or a lock on some key. |

In .NET the fields are one `KeyValueIntentWait` parameter of `IKahuna.LocateAndTryAcquireRangeLock`. `MaxIntentWaitMs`
cuts a larger limit. The server ignores the wait on a request over more than one key, on a `WriteFence`, and on a request
outside a transaction. The .NET client takes range locks for scans only, so it has no parameter for the wait.

### Lock answers

- When the key is free, the server takes the lock and answers `Locked`.
- When the limit passes, the answer is the refusal of a request without a wait, with the holder of that moment. A request
  that only the queue held back takes the lock at its limit.
- When the leader of the key changes, or a split or a merge moves the key, the answer is `MustRetry` without a holder. The
  caller sends the request again, and it goes to the new leader.

### Lock order

Waiting lock requests and waiting writes of one key stand in one queue, in the order in which they arrived.

- A `Shared` request that arrives while an `Exclusive` request or a write waits goes behind it. New readers therefore
  cannot keep a writer out.
- `Shared` requests next to each other take the lock together.
- A caller that was told that the key is free and lost it to a request that did not wait keeps its place for half a
  second.

Some requests do not go behind the requests that wait:

- A request of a transaction that holds a lock or a write.
- A request without a wait, a request over more than one key, and the `WriteFence` of a split or a merge.
- A locked read of the batched probe.
- A request that finds no room in the queue.

### Lock deadlocks

The rule for a holder is the rule of the writes: a transaction that holds locks does not wait for an older holder. It gets
`AlreadyLocked` at once. When an older transaction takes the key while such a request waits, the request ends in the same
way.

A place in the queue is a second kind of wait, and the comparison with the holder does not see it. For example, T3 is
older than T1. T3 has a `Shared` lock on B, T1 has a lock on A, and T2 waits for an `Exclusive` lock on B. T1 asks for a
`Shared` lock on B, and T3 asks for A. If T1 went behind T2, T1 would wait for T2, T2 for T3, and T3 for T1. Only a
transaction that holds nothing goes behind a waiting request, because no transaction can wait for it.

The caller must set `IntentWaitHoldsLocks` correctly. The server corrects a wrong `false` only when the transaction already
has a lock or a write on the same key, such as at the upgrade of a `Shared` lock. A caller that sends several lock
requests of one transaction at the same time must set it on all of them, because one request can have its lock while
another one waits.

### End of a lock wait

The leader of the key holds only a check, and takes no lock for a request that waits. A caller that cancels therefore
leaves no lock. The leader learns of the end of a holder in one of two ways:

- A commit, a rollback, and a released lock wake the queue at once.
- A lease that ends, a holder whose session is lost, and a lock over a wider range that a new holder takes wake nothing.
  The leader looks at the key again every 50 ms while a request waits for a lock.

The metrics are `kahuna.kv.lock_wait.parked`, `kahuna.kv.lock_wait.waiting`, `kahuna.kv.lock_wait.exits` and
`kahuna.kv.lock_wait.duration`, with the meaning of the metrics of the writes.

## Failure and regression coverage

`Aborted` is terminal for that transaction and requires a new transaction. `MustRetry` is an
unestablished outcome, not proof of rollback. Retry an unresolved durable finalize with the same
identity; see the coordinator guide for session and operation deduplication limits. A script that cannot
take its locks answers `MustRetry` before its first statement; run the whole script again.

The edge cases above are exercised by `TestEarlyWriteConflictAbort`, `TestSupersededIntentReads`,
`TestSnapshotReadRepeatability`, `TestSnapshotCommitClockFence`,
`TestPointLockOverCommittedUnsettledWrite`, `TestRangeLockOverDecidedIntent`,
`TestLeaderChangeLostStaging`, and `TestRangeLockLeaseHandoff` in `Kahuna.Server.Tests`. The read floor
is exercised by `TestTransactionalReadFloor`, `TestReadFloorRefresh`, `TestReadFloorRefreshCluster` and
`TestWholeRegisteredReadCluster`. Waiting writes are exercised by `TestWriteWait` and `TestWriteWaitCluster`, waiting
lock requests by `TestLockWait` and `TestLockWaitCluster`, and both by `TestWriteWaitRegistry` and by the simulation plans
with waiting transfers and waiting lock requests in `TestSimulationPlans`.
