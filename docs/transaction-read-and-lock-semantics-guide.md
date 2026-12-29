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

## Failure and regression coverage

`Aborted` is terminal for that transaction and requires a new transaction. `MustRetry` is an
unestablished outcome, not proof of rollback. Retry an unresolved durable finalize with the same
identity; see the coordinator guide for session and operation deduplication limits.

The edge cases above are exercised by `TestEarlyWriteConflictAbort`, `TestSupersededIntentReads`,
`TestSnapshotReadRepeatability`, `TestSnapshotCommitClockFence`,
`TestPointLockOverCommittedUnsettledWrite`, `TestRangeLockOverDecidedIntent`,
`TestLeaderChangeLostStaging`, and `TestRangeLockLeaseHandoff` in `Kahuna.Server.Tests`. The read floor
is exercised by `TestTransactionalReadFloor`, `TestReadFloorRefresh`, `TestReadFloorRefreshCluster` and
`TestWholeRegisteredReadCluster`.
