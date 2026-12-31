# Kahuna leadership fencing and apply-fingerprint guide

This guide explains two defenses against a write that a client saw acknowledged and the cluster
later did not have: the **quorum-confirmed gate on actor-only mutations**, which stops a leader that
lost its voters from staging writes and handing out locks from a memory nobody else sees, and the
**per-partition apply fingerprint**, which makes a replica whose apply stream diverged from the log
visible in the cluster's own signals, contains an identified incomplete projection (at a leader change,
in a background comparison after an inconclusive one, and after the peers report repeated fence
refusals) and stops a range split from copying out of an identified incomplete leader. It is written
for operators running a clustered Kahuna deployment.

Related guides: [cluster membership operations](cluster-membership-operations-guide.md),
[replication factor](replication-factor-guide.md), and
[load-based range splitting](load-based-range-splitting-guide.md).

---

## 1. Two leaders of one partition

A Raft leader that is cut off from its voters keeps believing it leads until a message from a higher
term reaches it. In that window the other voters elect a second leader. Kahuna handles the window
in three layers.

**Replication fails on its own.** Every direct write and every durable transaction phase is a Raft
proposal. While the leader cannot reach a voter quorum it cannot confirm a proposal, and the
caller receives a retryable unresolved result such as `MustRetry`. A missing acknowledgement is
not proof that the proposal cannot later commit; durable finalize retries retain their identity.
This layer needs no configuration.

**Reads confirm leadership through a quorum.** An authoritative read first runs a Raft read-index
round (`ConfirmLeadershipAsync`). A leader that cannot confirm answers `MustRetry`. A leadership lease
answers the round without a message while the acknowledgements of the voters renew it.

**An operation on named keys waits for the apply of those keys only.** A quorum holds an entry before
the leader applies it. A read-index confirmation therefore has a second half: it waits until this node
applied everything that was committed when the operation began. A scan of a key range keeps that wait.
An operation that names its keys keeps it only while an unapplied entry of this node can change one of
the keys. Otherwise the proof of leadership is enough (`ConfirmLeadershipLeaseAsync`), because nothing
that waits for its apply changes what the operation answers. An operation on an ephemeral key never
waits for the apply: ephemeral writes are not in the log.

| Operation | Waits for the apply of |
|---|---|
| Get, existence check, batched get or existence check, probe | Its keys |
| Staged set, delete or extend of a transaction, alone or in a batch | Its keys |
| Point lock, locked probe, Shared or Exclusive range lock on one key (`[k,k]`) | Its keys |
| Release of a point lock or of a range lock on one key | Its keys |
| Commit-time check of written and read keys | Its keys |
| Commit-time proof that the locks are in force | Nothing |
| Ephemeral read, write, lock or ticket | Nothing |
| Scan, prefix lock, any other range lock, WriteFence, locked range probe | Everything committed |
| Release of a prefix lock or of a range lock on more than one key | Everything committed |
| Batch of more than 512 keys | Everything committed |

A staged write, a lock grant and a commit-time check judge the committed head of the key, the prepared
intent on it, the decision of that intent's transaction, and state in the memory of the leader. The log
changes the head and the intent only through entries that name the key. A decision that is committed and
not applied yet leaves the intent undecided, so the operation answers a wait or a refusal, as it does one
moment before the decision commits. A commit is answered after its decision is applied on the node that
proposed it, so a client that has the answer does not meet that window. The proof of a lock asks for the
term and for lapsed leases, and no entry changes them.

The leader knows the keys because it proposes the entries. The write scheduler marks the keys of each
submission before the proposal, and the ordered apply of the entry takes the marks back (see the
[partition write-coalescing guide](partition-write-coalescing-guide.md), invariant 13). A submission
whose keys are not known, such as a copied page of a range move, and a proposal whose outcome is not
known, hold back every operation on the partition. Entries of an earlier leader need no mark: a node
publishes its leadership after it applied all of them.

`KeyScopedApplyWait` (on by default, `--disable-key-scoped-apply-wait` on the server) turns the rule
off, and every operation on named keys then waits for everything committed. The counters
`kahuna.kv.read.undelivered_key` and `kahuna.kv.mutation.undelivered_key` (tag `op`) count the
operations that kept the wait. The histogram `kahuna.kv.mutation.confirm` (unit milliseconds, tags `op`
and `lease`) is the confirmation of each operation that is not a read. `lease=miss` is a wait for the
apply, or a read-index round after the lease lapsed. The values of `op` are `staged_write`,
`lock_grant`, `lock_release`, `commit_check` and `ticket`.

**Actor-only mutations confirm leadership through a quorum.** Some operations change in-memory actor
state without a proposal:

- a set, delete or extend inside an interactive transaction (a staged MVCC entry plus a write intent),
- an exclusive point, prefix or range lock grant,
- a prepare, commit or rollback mutation ticket.

These operations pass the same confirmation the reads pass. A cut-off leader that
receives one answers `MustRetry`. The client retries against the current view, and nothing is left in
the cut-off leader's memory.

**A lock release is served for what the node holds, confirmed or not.** A release only drops state from
the node's own memory, and a lock found there was granted there. A node whose leadership a quorum did
not confirm still runs the release, but acknowledges only a lock of the transaction it holds.
This matters right after a peer fails: the leader's ack round can stall for a moment, the commit-time
lock proof then refuses the transaction as a lost lock, and the cleanup that follows must still drop
the locks the refused transaction holds on that leader. Gated on the same confirmation, the cleanup
was refused too, and the locks stayed until their lease ended.

**A release the node cannot vouch for travels to the other voters.** A node whose leadership is not
confirmed and that finds nothing of the transaction cannot say the lock is gone: the node may have
been deposed, and the lock may live on the leader the quorum did confirm. The node that starts such a
release sends it to every other voter of the partition at once. The confirmed leader releases, and its
answer is proof even when it held nothing. A follower forwards the release once more to the leader it
believes in, which is where the chain ends: the forward budget is spent, so a stale node that receives
it there answers `MustRetry` and cannot forward again. Only the node that starts a release fans it out,
so two nodes that both believe they lead cannot bounce one between them.

**A commit retries the releases it could not get acknowledged.** The commit answers at once; a detached
retry resends only the releases that no node acknowledged, with a delay that doubles from 50 ms to 1 s,
and resolves the leader again on each attempt, so a leader elected after the first attempt is found. The
retry stops when every release is acknowledged, when the latest lock lease of the transaction ends (the
lock is gone by then anyway), or when the node shuts down. The meters
`kahuna.transactions.lock_release_retries`, `kahuna.transactions.lock_releases_late` and
`kahuna.transactions.lock_releases_left_to_lease` count the attempts, the releases acknowledged late, and
the releases given up on.

**A release with no answer ends its pass at a time limit.** The locks of a transaction are released in
one pass: after a commit, in a rollback, or for a reaped session. Each release request of the pass has a
time limit, the Raft leadership confirmation timeout plus 3 s (5 s with the default timeout). The first
request with no answer at its limit ends the pass. That release and the releases not sent yet are
unacknowledged: the commit answers and the detached retry takes them, and a rollback answers `MustRetry`.
A pass whose requests all answer is not cut, so a rollback of many locks on a slow cluster still ends.
Each attempt of the detached retry has the same limit, so one release with no answer does not hold the
other releases. `kahuna.transactions.lock_release_passes_ended_at_limit` counts the passes that ended this
way. The limit covers the releases only. The leadership confirmations that a commit asks for before its
outcome is set, in the lock proof and in the prepare, depend on the Raft confirmation timeout. The
executor of the partition enforces that timeout, so an executor that is held does not enforce it.

**A node that names another leader asks its own Raft for no confirmation.** A leadership confirmation on a
node with no fresh lease is a question to the Raft executor of the partition. A consumer apply callback
that does not return holds that executor, and the question then gets no answer. Only the leader can
confirm, so a node whose published view names another node as the leader answers "not confirmed" without
the question, and the operation goes to that leader. The published view can be stale. The node that
receives the operation confirms its own leadership, and the forward budget bounds the hops. This applies
to every operation that passes the confirmation: reads, writes, lock grants and lock releases.

**A node that is shutting down takes no new work and trusts no belief of its own.** From its shutdown
signal until it is gone, a node refuses a new transaction session, a commit of a session it does not own,
and a lock grant, with `MustRetry`, so the sender resolves another target. A session begun there would be
coordinated by a node that is going away; a lock granted there would be dropped with it. The node still
serves releases, rollbacks and the finalize of the sessions it owns, so it cleans up what it can. Its
routing answers from no leadership belief of its own: a release it is asked to serve goes to another node
that hosts the partition, which resolves the leader from a live Raft. The node logs one line at dispose
with the count of refused requests.

### The check-quorum step-down

Kommander can also make the cut-off leader step down by itself: a leader that hears no same-term ack
from a majority of its voters for `HeartbeatInterval × CheckQuorumIntervalMultiplier` reverts to
follower. This bounds the two-leader window to a few seconds instead of the length of the network
fault.

| Setting | Server option | Embedded option | Default |
|---|---|---|---|
| Check-quorum step-down | `--raft-enable-check-quorum` | `EmbeddedKahunaOptions.EnableCheckQuorum` | on |
| Window, in heartbeat intervals | `--raft-check-quorum-interval-multiplier` | `EmbeddedKahunaOptions.CheckQuorumIntervalMultiplier` | 0 = derived from the election timeout |

The standalone `EmbeddedKahunaNode(options)` constructor always disables check-quorum and backfill.
Its in-process phantom witnesses auto-acknowledge but store no data and cannot become leaders; scheduler
or GC pauses should not depose the sole real node. The cluster constructor retains the configured
check-quorum setting, including `EmbeddedKahunaCluster` members. This is not additional failure tolerance
for standalone hosts: only their own backend/WAL can preserve data through process loss.

The standalone constructor marks both overrides in `RaftConfiguration.IntendedFenceDeviations`. Kommander's
startup safety audit then logs each one at Information with the reason, not at Warning. A cluster node that
turns either fence off still logs a Warning.

The server flag takes a value: pass `--raft-enable-check-quorum false`, or set the environment variable
`KAHUNA_CHECK_QUORUM=0`, to turn the step-down off.

With the multiplier at 0 the window equals the start of the election timeout (2 s by default), which is
the largest window that still steps an isolated leader down before any follower can start an election.
An explicit multiplier must keep the window at or below that start; Kommander refuses to start otherwise.

### The term fence and the leadership-lost purge

Kommander 1.7.4 adds two primitives, and Kahuna uses both.

**Every proposal carries the term it was admitted under.** A direct write, a lock transition and
every durable transaction phase read `GetPartitionTerm` at admission and stamp the Raft proposal
with it. The Raft executor compares the stamp with its current term before it appends anything. A
node that lost leadership and won it again in a newer term between admission and flush refuses the
proposal with `TermMismatch`, which Kahuna answers as `MustRetry`. The retry re-judges the write under
the current leadership.

**Leadership loss drops belief-only state.** When Raft reports that this node stopped leading a
partition, every key-value shard drops the staged transactional entries, their write intents, and
the exclusive prefix and range locks of that partition. Committed entries stay. A key space with more
than one range has one partition for each range, and one shard holds the range locks of all of them. The
shard drops the range locks that the lost partition granted and keeps the range locks of the other
partitions of the key space, which the node can still lead. The node logs:

```
KeyValues: leadership of partition 2 lost in term 1; dropping the staged transactional writes and exclusive locks admitted under it
```

A transaction that staged on the old leader does not fail at its next step by itself: the current
leader has no memory of the key, so a read or a write of it pins the committed head as if the
transaction had never touched the key. The coordinator catches it instead. Every staging folds its
revision into the coordinator, and a restaging of the same key must continue that chain (one above
after a set or delete, equal after an extend); a point read of a staged key must answer the staged
revision. A restaging or a read that does not match marks the transaction, and its commit is refused
with the reason `Lost staging: …` — `Aborted` for an interactive session, `MustRetry` for a script, which
is self-contained and re-runs as a new transaction (see the lock proof below for the same split). The
durable record classes the abort as `LostExclusion`. The counters are `kahuna.kv.staged_chain_breaks`
(detections), `kahuna.kv.staged_chain_break_aborts` (commits refused) and
`kahuna.kv.staged_chain_break_rollbacks` (transactions with a detection that were rolled back or reaped
before any commit attempt). Every detection ends in one of the two, so a detection that neither explains
is a transaction still open. A detection also fires when a node that does not lead the partition answers a
read from its own state, because that state has no staging; the section on forwarded reads below closes
that path. A blind write with no earlier staging of the key needs no fence: it is last-writer-wins by
design, and a write under a point lock carries the lock's committed base, which the prepare compares
with the head.

### Locks lost at a leader change

The purge also drops every lock of the partition: point locks (a point lock is a write intent), prefix
locks, and range locks in every mode. A lock is what makes a pessimistic transaction's reads one
consistent cut, and nothing tells the transaction that it is gone. Its coordinator still lists the lock.
The new leader answers a renewal, a Shared-to-Exclusive upgrade or a repeated acquire as a fresh grant.
In between, the new leader grants the same keys to another transaction.

The committed base a point lock reports does not cover this. A consumer that reads a row under a Shared
range lock, then upgrades and takes the exclusive point lock, has its base observed at that last grant.
When the Shared lock was lost before it, the base is the competitor's commit, every base check passes,
and the value written was computed from the row as it was before. A transaction that only reads has no
base at all.

So the lock itself is proven, by the Raft term:

- **Every lock grant reports the term it was issued under.** The locator reads `GetPartitionTerm`
  before the leadership confirmation that admits the grant, and reports it with the partition and a key
  that routes to it (`LockGrantTerm`). The value travels through an ambient capture (`LockGrantScope`),
  across the gRPC lock responses, and into the operation's completion, so the coordinator folds it with
  the lock. The read comes before the confirmation on purpose: a node deposed in between would otherwise
  report the new leader's term for a lock that exists only in its own memory.
- **The coordinator keeps one term per partition.** The first grant on a partition fixes it. A later
  grant on the same partition under another term marks the transaction: the leadership changed, and the
  locks granted before it are gone. The coordinator's own range-lock renewals are folded the same way.
- **The commit proves the term.** A probe with the `LeaderTerm` check asks the confirmed leader of each
  partition whether it is still in that term. A term has one leader, and a node that stops leading can
  only lead again in a later term, so the same term means the same leader, uninterrupted since the grant,
  with the lock still in its memory. The node that answers confirms its own leadership with a quorum
  first: a follower shares the leader's term and must not vouch for it. A node already past the term
  answers the change at once, and a node that cannot confirm answers `MustRetry`. The probe runs in the commit-conflict barrier: for the two-phase
  flow that is after the prepares are durable, when replicated intents have taken over the protection of
  the written keys. A transaction with no writes runs it as its whole commit.
- **The same probe proves the lease.** The same leader is not always the same exclusion: a range lock is a
  lease, and when it runs out the leader lets other transactions into the range without telling the
  holder. The actor that first finds a range lock dead records its holder in a node-wide registry
  (`LapsedRangeLockRegistry`) in the same turn, before it grants or admits anything the lock would have
  refused. The `LeaderTerm` probe reads the registry after the leadership confirmation and answers
  `Unlocked` for a transaction found there, which the coordinator refuses as a lost lock. A renewal that
  re-creates the lock does not remove the record. The lease of a lock an actor holds is measured on the
  node's monotonic clock (`KeyValueRangeLock.LeaseEndsAtTick`), not on the hybrid logical clock: a stepped
  wall clock anywhere in the cluster moves the HLC forward by the step at once, and must not end leases
  that have time left. The HLC deadline (`Expires`) is the form the lease travels in, recomputed from the
  time left whenever a lock is copied out of its actor.
- **The one-phase bundle carries the term.** The bundle validates before it proposes, so a leader change
  between the two would let a leader that never held the locks accept it. With
  `OnePhaseApplyTimeValidation` the bundled commit carries the term of the anchor partition's grants
  (`lockGrantTerm`), and every replica rejects it at apply unless the log entry itself was proposed in
  that term. The term covers point, prefix and range locks, for pessimistic and optimistic transactions. An
  optimistic transaction with a prefix or range lock on another partition uses the two-phase flow (gate
  outcome `lock_off_partition`). Without apply-time validation a multi-process group sends a transaction
  that holds a lock through the two-phase flow (gate outcome `held_lock`).
- **A staged prepare carries the term.** The staged commit also validates before it proposes. Each of its
  prepares names the term in which the leader of the partition confirmed the write intents of the
  transaction (`ExclusionTerm`), and every replica refuses the prepare in another term. A transaction that
  holds a lock on a partition with no written key uses the two-phase flow (transaction lifecycle guide,
  §6.3.2).
- **The leader checks the lease again before it appends a one-round commit.** The bundle and the staged round
  have no lock proof after their prepares, so a lease can end between the proof and the append. The leader
  reads the registry after it merged the commit timestamp into its clock, and it refuses the append for a
  transaction found there (`kahuna.durable_tx.lapsed_lock_propose_refusals`). The transaction lifecycle guide,
  §6.3.1, gives the reason for the order.

A failed proof refuses the commit with the reason `Lost lock: …`. Nothing the transaction staged was
committed, and no conflict was observed: the durable record classes the abort as `LostExclusion`, not
`Conflict`. An interactive session gets `Aborted` and starts a new transaction, because its reads under
the lost lock cannot be repeated. A script gets `MustRetry`: it is self-contained, so the client layer
re-runs it as a new transaction, which takes its locks from the current leader. The proof also fails
closed when the lock's key now routes to another partition (the range moved) and when no leader confirms
the term after a few attempts; a proof that failed closed without a real loss costs a script one re-run.

```
Refusing to commit transaction HLC(1:…): partition 2 is no longer led under term 3, in which it granted this transaction a lock; the lock was dropped by the leader change
```

Limits of the proof:

- The lapse of a prefix lock is not recorded. A prefix lock whose lease ends before the commit is not found
  when the leader stays the same, and a row that entered the key space in that time does not stop the commit.
  Give a prefix lock a lease that is longer than the transaction, or use a range lock over the key space.
- A node that predates the term report answers none, and the locks it granted are not checked.
- A split moves a part of a held range lock to a new partition. That partition reports no grant to the
  coordinator, so a later leader change of it is not found.

### Reads forwarded between nodes

A node that does not lead a key's partition forwards the read to the leader. The target comes from the
node's own view: a hosted partition knows its leader, and a node that hosts no replica of the partition
takes the gossiped leader hint, or, when the hint has no answer, any voter of the committed replica
set. During a leader transfer or a placement move that view is stale for a while, so a forwarded read
can arrive at a follower, or at the node that led the partition a moment ago.

The single-key read and exists handlers always routed the key again on arrival. The batched get-many
and exists-many handlers did not: they served the keys from the local actors on the sender's word, and a
follower answered its own state as a committed read. A consumer that computes a new value from such a
read, then takes the exclusive point lock on the true leader and writes, passes every base check: the
lock's base is the leader's head, and the stale value replaces it. The acknowledged writes the follower
had not applied are lost. The nightly Elle soaks found this during a node drain, as an acknowledged
append absent from every later read, six seconds after a leader transfer to a replica that had just
caught up. The term proof above does not see it: the lock grant and the commit both happen on the new
leader, in its term; only the read went elsewhere.

Every inter-node read handler now routes the keys again on arrival, as the single-key handler does. A
partition this node leads is served from local state after the quorum-confirmed leadership check. A
partition it does not lead is forwarded to the leader this node knows, within the forward budget: a
gateway's forward is the first hop, and the receiving node has exactly one more, which is the hop the
budget keeps for a replica whose leader resolution is better than the gateway's guess. A node past the
budget answers `MustRetry`, never its own state. The in-memory transport used by the embedded cluster
and the tests always took the routing path, which is why the gap was visible only on the gRPC wire;
`TestForwardedBatchReadLeadership` drives the gRPC handlers on a follower whose apply was held back.

### Log lines

A node that refuses an actor-only mutation because it believes it leads but its quorum did not
confirm logs, at warning level and at most once per partition every 5 s:

```
Refusing an actor-state mutation on partition 2: node n4:8082 believes it leads but a quorum of voters did not confirm the leadership. A second leader may be serving this partition; the caller gets MustRetry
```

One of these lines is the two-leader window itself. Expect a few during a failover. A stream of them
on one node means that node is cut off from its voters and the step-down has not fired.

A commit's cleanup that could not get every lock release acknowledged retries them detached, and logs
at the end of the retry. At information level when the retry succeeded:

```
Transaction HLC(1:…): every mandatory lock release after the commit finalize was acknowledged on retry, after 3 attempt(s) and 420 ms
```

At warning level when it gave up:

```
Transaction HLC(1:…): 2 mandatory lock release(s) after the commit finalize were not acknowledged after 11 attempt(s) and 10060 ms, and the retry stopped because the lock lease ended; the locks stay until their lease ends
```

The locks named by the transaction lapse with their lease (`range_lock_expires_ms` for a range lock, the
lock's own `expiresMs` otherwise), and writers into their range wait for them meanwhile. A node that was
deposed in that window drops the lock earlier, when it learns of the loss. A retry that stopped because
the node is shutting down names that as its reason.

A node that refused requests after its shutdown signal logs once at dispose, at information level:

```
Node shutdown refused 7 request(s) after the shutdown signal (new sessions, forwarded commits and lock grants)
```

---

## 2. The apply fingerprint

Every node keeps, per partition, an **apply fingerprint**:

| Field | Meaning |
|---|---|
| applied kv log id | the highest key-value log id the node applied for the partition |
| committed heads | the number of keys the node's committed-head ledger holds for the partition |
| head digest | the sum, modulo 2^64, of a mixed hash of the key and the revision of each committed head |
| head revision total | the sum of the revisions of the committed heads |
| live intents | the number of prepared intents the node holds whose keys route to the partition |
| intent digest | the sum, modulo 2^64, of a mixed hash of the key, the transaction attempt and the staged revision of each live intent |

The committed-head ledger is a pure function of the log. Two replicas at the same applied log id must
therefore hold the same committed heads: the same count, the same head digest and the same revision
total. A replica that does not is a replica whose apply stream diverged: a snapshot install marked
entries applied without delivering them, an import rewound the application below its cursor, or it
alone rejected a bundled commit. Such a replica misses acknowledged writes and holds settled
transactions' intents as read-only keys, and nothing else in normal operation reveals that.

The applied id describes the projection the node holds now. When a node stops hosting a partition,
the purge of its rows sets the applied id back to 0 and drops the committed-head ledger before it
deletes the first row. A replica that is added back to the partition later reports only the entries
it applies again. Without the reset, it reports the id of its earlier tenure over an empty
projection until the backfill arrives, and the comparison at the leader change gates a healthy
replica. A whole-partition install sets the applied id to the install boundary, also when the id was
above it.

The live-intent fields are not a pure function of one partition's log. They count the intents whose
keys route to the partition, and after a range move the log that carried an intent can be the source
partition's log. A difference in the live intents is reported, and it never names a side by itself.

The digests detect a key held at another revision when the counts are equal: a replica that missed
the second commit of a key holds as many heads as its peers. The digests are **not a hash of values or
a complete equivalence proof**: two replicas can hold different values at the same revisions and
report equal digests. An inconclusive comparison does not certify a replica. A node of an older build
reports the counts without the digests, and the comparison uses the counts alone for that node.

The fields are read as one snapshot: the apply path brackets every entry with a per-partition
version, and the read retries until it sees the same even version before and after, so an apply
landing between the reads cannot pair one entry's counts with the previous entry's id.

### Where the fingerprint is visible

- **Log line at every leadership change**, one per node:
  `KeyValues: leader for partition {P} is now {Node} (local applied kv log id {Id}, committed heads {N}, live intents {M})`.
- **Gauges** on the `Kahuna` meter, tagged by `partition`:
  `kahuna.keyvalues.applied_log_id` and `kahuna.durable_tx.committed_head_ledger_entries`.
- **Inter-node read** `GetPartitionApplyFingerprint`, answered by any replica from its own memory.

### The comparison at every leader change

When a partition's leader changes, **every replica** of the partition (the new leader and each
follower) compares the leader's fingerprint with every other replica's, off the notification path.
One attempt is bounded to 5 s and 2 s per peer; the comparison retries every 250 ms for up to 10 s
until it is *conclusive* (every peer compared at the leader's applied log id) or a divergence is
found, and runs once more for a leader change that lands while it is running. A window that closes
without comparing every peer is logged at warning level and counted in
`kahuna.keyvalues.apply_fingerprint_inconclusive`: that is not a pass, an uncompared peer may be the
diverged one.

A peer at the same applied log id with different committed heads or live intents is reported by the
leader:

```
KeyValues: apply divergence on partition 2 at leader change: leader n4:8082 holds 107 committed heads (revision total 3120) and 0 live intents but replica n5:8084 holds 122 heads (revision total 3398) and 0 intents at the same applied kv log id 4909; the counts differ. One replica's apply stream diverged from the log (leader n4:8082 is the incomplete one); served from the incomplete state, reads miss acknowledged writes and settled intents hold their keys
KeyValues: apply divergence on partition 3 at leader change: leader n4:8082 holds 12000 committed heads (revision total 39999) and 0 live intents but replica n5:8084 holds 12000 heads (revision total 40000) and 0 intents at the same applied kv log id 5120; the counts are equal, but the head digests differ: at least one key has a different committed head. One replica's apply stream diverged from the log (leader n4:8082 is the incomplete one: its committed heads differ from the heads that 2 of the 3 replicas hold); served from the incomplete state, reads miss acknowledged writes and settled intents hold their keys
```

The line is at error level and the counter `kahuna.keyvalues.apply_divergence_detected` increases
once per divergent peer. The comparison names the incomplete replica by two rules:

- **Fewer committed heads** at the same applied id is the incomplete replica, because heads only grow
  along the log.
- **Other heads at an equal count** name a replica when a majority of the replica set holds the same
  heads (the same count, head digest and revision total) and the replica does not. With three
  replicas, two replicas that agree name the third. A replica that was not compared counts in the
  size of the replica set but in no group. With two replicas, or with three replicas and one not
  compared, no majority can form and no side is named.

A replica in the majority is never named. When the count rule points at a replica of the majority, the
line says so and names no side. When only the live intents differ, no side is named: a replica that
missed settlements holds more, and a replica whose prepares were erased holds fewer. The divergence is
reported but nothing is contained. The heads name the side once the affected commits settle, and
recovery's peer cross-check (transaction lifecycle guide, §6.7) names it for a held intent.

### The comparison after an inconclusive comparison

A comparison that does not compare every replica can miss an incomplete leader: with three replicas
and one not compared, only the count rule applies, and a leader one commit behind on a key keeps
serving the partition. A leader whose comparison ended without comparing every replica, and without
naming itself, compares again in the background:

- The first round runs 1 s after the comparison. The delay doubles after each round, up to 60 s.
- Each round tries for 2 s to compare every replica. A round that does not settle is logged at debug
  level and is not counted as inconclusive.
- The rounds stop when a comparison is conclusive, when a comparison names this node and the node
  contains itself, or when the node no longer leads the partition. A leader-change comparison or a
  comparison started by a report of fence refusals (below) also ends the rounds when it settles.
- The node keeps serving the partition while it waits. With a replica down, every comparison is
  inconclusive, and a gate would stop every partition that the replica holds.

Each round increases `kahuna.keyvalues.apply_fingerprint_retries`. The node logs the start and the end
of the rounds for a partition at information level:

```
KeyValues: the apply fingerprint comparison of partition 3 did not compare every replica, and n4:8082 leads the partition; it compares again in the background, first in 1000 ms, until a comparison settles or it no longer leads the partition
KeyValues: background apply fingerprint comparison of partition 3 on n4:8082 ended after 4 rounds and 15210 ms: a comparison settled
```

### Reports of repeated fence refusals

A leader one commit behind on a key builds each write of the key on a base below the head that its
peers hold. The peers' fences refuse every such prepare, and the key takes no writes. The leader's own
fence judges against the same stale projection, so the leader alone has no evidence.

When a replica's fence refuses prepares of one key 5 times in a row at the same (base, head) pair, the
replica sends a report to the partition's leader (inter-node call `ReportFenceWedge`). The leader
compares the partition's fingerprint with its replicas when it holds a lower head of the key, or none.
The report is not evidence: only the comparison names a side, by the rules above. A replica sends at
most one report each 10 s for a partition, and a leader starts at most one comparison each 10 s for a
partition. A node of an older build does not answer the call, and the report is then dropped.

```
KeyValues: the fence of n5:8084 refused prepares of key acct/17 on partition 3 again and again against its committed head 9; asking leader n4:8082 to compare its apply fingerprint with its replicas
KeyValues: replica n5:8084 reports that its fence refused prepares of key acct/17 on partition 3 again and again against committed head 9, and n4:8082 holds head 8 for the key (-1: none); comparing the partition's apply fingerprint with its replicas
```

`kahuna.keyvalues.fence_wedge_reports{outcome}` counts the reports: `sent` on the replica, and on the
leader `compared`, `head_not_behind`, `rate_limited`, `not_leader`, `not_hosted` and
`comparison_running`.

### Containment

Detection alone changed nothing in the fault soaks that found these shapes: the short replica led,
served reads that missed acknowledged writes, and the partition went read-only on its held intents.
A divergence that indicts the local node is confirmed by a second comparison and then contained:

- **The partition is gated on that node.** Every locally served read or write of the partition
  answers `MustRetry` and routes to the leader: the locator's leadership helpers answer "not the
  leader here", a leader resolution naming the node answers "no target", and a read of the key
  served from the local actors answers `MustRetry`. Logged once at error level
  (`KeyValues: partition {P} is gated on {Node} after {moment}: …`, where the moment is `leader
  change`, `comparison retry` or `fence refusals`), counted as
  `kahuna.keyvalues.apply_divergence_contained{action=gated}`.
- **A gated leader relinquishes.** It hands the partition to the fullest peer the evidence names, or
  to a replica of the majority when the heads named it (`TransferLeadershipAsync`; `action=transferred`), or steps down when the transfer is refused
  (`action=stepped_down`; `action=relinquish_failed` when neither worked). A gated node elected again
  relinquishes at once on the flag, without re-probing.
- **A gated replica withholds its candidacy** (`IRaft.SetCandidacyWithheld`, Kommander 1.8.1): it
  never campaigns and ignores a leadership transfer aimed at it, so no election seats the incomplete
  projection. Released when the gate clears.
- **A gated replica asks to be re-seeded** (`IRaft.RequestReseedAsync`, renewed every minute while
  gated; `apply_divergence_contained{action=reseed_requested}`). Kommander holds the replica's
  committed applies, the leader takes a fresh checkpoint and ships a whole-partition snapshot marked
  as requested, and the replica installs it even though its own log already covers the index. The
  request is refused while the replica still leads, so it follows the relinquish. A node that no
  longer leads drops a request it receives. So when another node becomes the leader after a
  request, the gated replica asks again at once and does not wait for the next renewal. The first
  request always waits 500 ms, because the relinquish is itself a leader change. Kommander re-sends
  a pending request without re-arming the bound of the apply hold.
- **The gate clears when the whole-partition install replaces the projection**
  (`kahuna.keyvalues.apply_divergence_repaired`; the install boundary also moves the fingerprint's
  applied id to the checkpoint entry, so the fingerprints line up at the next committed entry).
  Recovery time depends on checkpoint, export, staging, installation and quorum availability; there
  is no subsecond operational guarantee. See the [snapshot guide](snapshot-and-raft-recovery-guide.md).

The apply path contains a partition without a comparison when a commit names a value that the node
cannot install. A by-reference materialization record, or a materializing resolve, that finds no
prepared intent of its transaction is checked against the node's own state: a queued write of the key,
the committed-head memory, and then the durable row, which is read off the apply path. A record is
checked by revision and a resolve by commit timestamp. A second copy of a settlement passes the check,
because the first copy installed the value. When nothing reaches the commit, the replica holds no
source for a committed value: it counts `kahuna.kv.materialization_intent_missing`, logs the
transaction, the key and the log entry at error level, and gates the partition as above. A replica
whose apply refused a prepare that its peers installed is found this way at the settlement of that
transaction. A key that the partition no longer owns is not counted. An entry that an installed
snapshot already reflects is counted and does not gate.

The split's pre-copy comparison (below) reports through the same path but does not contain: it runs
on the meta-partition leader, not on the diverged node.

### The comparison before a range split

A range split copies the moving half through the source partition's leader. Before the bulk copy,
the split runs the same comparison on the source partition. If the comparison names the leader as the
incomplete side, by its head count or by the heads of a majority, the split is refused with the
retryable outcome `SourceStateIncomplete`, and
`kahuna.range.split.incomplete_source_refusals` increases. The trigger retries the split on its next
cadence. A replica behind the leader is reported through the leader-change path and the split
proceeds, because the copy reads the leader.

### The leader's apply order

The apply fingerprint detects a divergence; the rule below prevents the one in which an ex-leader alone
rejects a bundled commit its peers admitted, seconds after a graceful handover, and one acknowledged
write is then missing on that replica.

The transaction-record and prepared-intent stores have exactly one live writer on every node: the
per-partition consumer apply that Raft drives in log order. The write scheduler's completion for a
locally proposed durable entry runs when the proposal is quorum-durable, which is before the leader's own
consumer apply of that entry and of the entries below it, and can also trail that apply by an arbitrary
delay (a handover storm is exactly such a delay). It therefore never applies the delta. It waits for the
ordered apply of its entries and reads the result that apply recorded, so a prepare is judged against a
competitor's intent, and a bundled commit against the committed-head ledger, at the entry's own log
position and only there.

The wait is only served while the node leads the partition. A leader whose device stalls is stepped
down by Kommander's durable-write watchdog (3 s by default), and its own apply then cannot advance until
the device heals, while the entries it proposed are quorum-durable and are applied and judged by the new
leader. Serving the wait out there would only turn the stall into a long unknown outcome at the client, so
the moment leadership moves away every parked completion is released and answered as **unobserved**, which
the producer treats exactly like "not committed": it re-drives against the current leader, where the same
entries are idempotent in the log. One bound (10 s, the proposal timeout) covers a whole submission, never
one per entry, and a completion that exhausts it is answered the same way.

Three counters watch the rendezvous:

| Metric | Meaning |
|---|---|
| `kahuna.durable_tx.ordered_apply_waits_released_on_leadership_loss` | Completions released before the ordered apply because the node stopped leading the partition. Bursts at every leadership change with writes in flight; the producers retried against the new leader. |
| `kahuna.durable_tx.ordered_apply_wait_timeouts` | Completions that did not see the ordered apply of their committed entry within the bound while the node still led. The producer retried. A sustained rate means a leader's apply stream is stalled without the watchdog stepping it down, or completions and applies disagree on log identity. |
| `kahuna.durable_tx.ordered_apply_results_displaced` | Completions that trailed the ordered apply by more than the result window and read the acknowledgement back from the store. Expected to stay at zero. |

The node logs the release once per leadership change, at information level, and a timed-out completion at
warning level:

```
Released 116 durable completions parked on the ordered apply of partition 1 (leadership lost in term 3); this node no longer leads it, so their producers re-drive against the current leader, where the same entries are idempotent
Completion of committed durable entry #4917 on partition 2 (PreparedIntent) did not see its ordered apply within 10000ms while this node still led the partition; answering the producer as unobserved so it re-drives against the current leader instead of applying the entry out of log order here
```

---

## 3. Metrics

| Metric | Type | Meaning |
|---|---|---|
| `kahuna.keyvalues.applied_log_id{partition}` | gauge | Highest kv log id this node applied for the partition |
| `kahuna.durable_tx.committed_head_ledger_entries{partition}` | gauge | Committed heads this node holds for the partition |
| `kahuna.durable_tx.committed_head_ledger_size_floor_raises` | counter | Times a partition's ledger passed `CommittedHeadLedgerMaxEntries` and moved its horizon nearer |
| `kahuna.durable_tx.committed_head_ledger_over_budget` | counter | Warnings that a ledger stays over its budget with its horizon at the 15-second minimum |
| `kahuna.keyvalues.apply_divergence_detected` | counter | Replicas found divergent at a leader change, in a background comparison, after a report of fence refusals, or before a split |
| `kahuna.keyvalues.apply_fingerprint_inconclusive` | counter | Leader-change comparisons that could not compare every peer inside the retry window |
| `kahuna.keyvalues.apply_fingerprint_retries` | counter | Rounds of the background comparison that a leader runs after a comparison that did not compare every replica |
| `kahuna.keyvalues.fence_wedge_reports{outcome}` | counter | Reports of repeated fence refusals of one key: `sent` on the replica; `compared`, `head_not_behind`, `rate_limited`, `not_leader`, `not_hosted`, `comparison_running` on the leader |
| `kahuna.keyvalues.apply_divergence_contained{action}` | counter | Containment actions on this node: `gated`, `transferred`, `stepped_down`, `relinquish_failed` |
| `kahuna.keyvalues.apply_divergence_repaired` | counter | Gated partitions whose projection a whole-partition install replaced |
| `kahuna.kv.materialization_intent_missing` | counter | Committed values with no source at apply: a by-reference record or a materializing resolve found no prepared intent, and the node's state is below the commit |
| `kahuna.transactions.recordless_intents_stale_detected` | counter | Record-less holds a majority of the replica set had already settled (transaction lifecycle guide, §6.7) |
| `kahuna.kv.staged_chain_breaks` | counter | Transactions observed to have lost a confirmed staging: a leader change under the transaction, or a read answered by a node that does not lead |
| `kahuna.kv.staged_chain_break_aborts` | counter | Commits refused because the transaction lost a confirmed staging |
| `kahuna.kv.staged_chain_break_rollbacks` | counter | Transactions that lost a confirmed staging and were rolled back or reaped before any commit attempt |
| `kahuna.transactions.lock_grant_term_changes` | counter | Transactions whose lock grants on one partition reported two leadership terms |
| `kahuna.transactions.lost_lock_aborts{detected}` | counter | Commits refused because a lock could not be proven held: `regrant`, `commit_probe`, `range_moved`, `unconfirmed`, `bundle_apply`, `lease_lapsed` |
| `kahuna.durable_tx.one_phase_gated_commit_leader_change_rejections` | counter | One-phase bundled commits rejected at apply because another term than the lock grants' proposed them |
| `kahuna.durable_tx.lapsed_lock_propose_refusals` | counter | One-round commits that the leader did not append because the lease of a range lock ended after the lock proof |
| `kahuna.durable_tx.staged_prepare_refusals{reason=exclusion_lost}` | counter | Staged prepares refused at apply on this node because another term than the one that confirmed the write intents proposed them |
| `kahuna.range.split.incomplete_source_refusals` | counter | Splits refused because the source leader's state was incomplete |
| `kahuna.durable_tx.ordered_apply_waits_released_on_leadership_loss` | counter | Durable completions released because the node stopped leading the partition |
| `kahuna.durable_tx.ordered_apply_wait_timeouts` | counter | Durable completions that never saw the ordered apply of their committed entry |
| `kahuna.durable_tx.ordered_apply_results_displaced` | counter | Durable completions that read their acknowledgement back from the store |

Alert on any increase of the divergence counters; `apply_divergence_contained{action=gated}` without a
matching `apply_divergence_repaired` within a few minutes is a re-seed that is not landing (check the
leader's `Re-seed of …` and the replica's `Re-seed request expired` lines).
