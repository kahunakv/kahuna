# Kahuna reusable transaction coordinator guide

This guide explains how Kahuna coordinates interactive key/value transactions, how to use the
transaction session safely, and how the server keeps a complete working set through retries,
concurrent finalization, failures, and recovery. It is written for two audiences:

- **Developers using Kahuna** who want to choose transaction policies, commit or roll back a session,
  and understand what each outcome means.
- **Developers maintaining Kahuna** who need the lifecycle, routing, durability, and cleanup
  invariants in one place.

No knowledge of the coordinator internals is required.

> **Internals.** This guide covers the *interactive session API and its semantics*. For
> the end-to-end execution path — how a request travels from gRPC/REST/embedded through routing and
> staging into durable-intent 2PC, out through the partition write aggregator to the Raft WAL and the
> persistence backend, and what happens in the deferred-settlement window afterwards — read
> [transaction lifecycle guide](transaction-lifecycle-guide.md). For the aggregator's batching and backpressure knobs in depth,
> read [partition write-coalescing guide](partition-write-coalescing-guide.md).

---

## 1. Overview

An interactive transaction can touch keys owned by several partitions and several nodes. The
coordinator is the server component that turns those separate operations into one transaction.

**The server owns the transaction working set.** As operations
complete, the coordinator records the keys that changed, the reads that may need validation or MVCC
cleanup, and every point, prefix, and range lock that was acquired. Commit and rollback use that
record directly; they do not accept a client-built list of work to finalize.

That gives Kahuna three useful properties:

1. A successful operation cannot be accidentally omitted from commit or cleanup.
2. Finalization can close the session, drain work already in flight, and reject anything that arrives
   too late.
3. Retries can be deduplicated with an operation identity instead of applying the same mutation twice.

For persistent transactions that need a recoverable commit decision, the coordinator finalizes through
durable-intent 2PC: a replicated canonical record decides the outcome and each modified key's committed
value is staged as a replicated intent. If the live coordinator disappears, the participant partition
leaders finish or presume-abort the transaction from that record, because the prepared writes and the
decision are durable.

> **Concept — coordinator and participant.** The coordinator owns the transaction-wide decision and
> working set. A participant is a key/partition that performs one of the transaction's reads, writes,
> or locks. They may live on different nodes.

---

## 2. Using an interactive transaction

Interactive sessions are available through the gRPC transport. The REST communication implementation
does not expose session start, commit, or rollback.

A typical persistent transaction looks like this:

```csharp
using Kahuna.Client;
using Kahuna.Shared.KeyValue;

CancellationToken cancellationToken = CancellationToken.None;

string[] urls =
[
    "https://localhost:8082",
    "https://localhost:8084",
    "https://localhost:8086"
];

KahunaClient client = new(urls);

KahunaTransactionOptions options = new()
{
    Locking = KeyValueTransactionLocking.Pessimistic,
    Timeout = 10_000,
    DecisionDurability = DecisionDurability.Durable
};

await using KahunaTransactionSession session =
    await client.StartTransactionSession(options, cancellationToken);

KahunaKeyValue debit = await session.SetKeyValue(
    "accounts/alice",
    "90",
    durability: KeyValueDurability.Persistent,
    cancellationToken: cancellationToken);

KahunaKeyValue credit = await session.SetKeyValue(
    "accounts/bob",
    "110",
    durability: KeyValueDurability.Persistent,
    cancellationToken: cancellationToken);

if (!debit.Success || !credit.Success)
    throw new InvalidOperationException("The transaction write was not accepted.");

if (!await session.Commit(cancellationToken))
    throw new InvalidOperationException("The transaction did not reach a final outcome.");
```

Call `Commit` explicitly when the work should become visible. Disposing a still-pending session calls
`Rollback`, which makes `await using` a convenient safety net for exceptions and early returns.
`AutoCommit` is present on `KahunaTransactionOptions` and is carried on the wire, but the current
interactive session does not use it to commit during disposal; an explicit `Commit` is still required.

The session exposes `Status`, `TransactionId`, `Handle`, and `RecordAnchorKey` for diagnostics and
advanced integrations. Ordinary callers should keep the session object and let it carry the routing
identity. After finalization starts, do not issue more reads or writes through that session.

### Supported session operations

`KahunaTransactionSession` provides transaction-scoped variants of:

- set and conditional set;
- get and exists;
- extend and delete;
- batch delete;
- bucket/prefix reads;
- bounded range reads;
- commit and rollback.

The session acquires the needed write or predicate locks for its locking mode. The server records
confirmed lock acquisitions and releases, so the local lock sets in the SDK are only an optimization
that avoids redundant acquisition calls; they are not the source of truth for finalization.

### Choosing transaction options

| Option | What it controls | Guidance |
|---|---|---|
| `Locking` | Pessimistic or optimistic concurrency behavior. | Use pessimistic when reads need point/predicate locks. Use optimistic when conflicts should be detected from read observations at commit. |
| `Timeout` | Session operation/finalize drain deadline in milliseconds. | Choose a value long enough for the largest expected participant fan-out. Non-positive values use the server default. |
| `AsyncRelease` | Whether eligible post-commit cleanup may continue asynchronously. | Leave off when prompt cleanup matters. Rollback still requires confirmed mandatory releases before it reports success. |
| `ReadValidation` | Whether reads are tracked and checked for revision/write-intent changes at commit. | Optimistic locking always validates its read set at commit (validate-at-commit is what makes it optimistic), so `Optimistic` transactions perform the check regardless of this value. `TrackAndValidate` additionally requests the read-set check for a `Pessimistic` transaction; `None` on a pessimistic transaction relies on its locks alone. |
| `ReadTimestamp` | A historical HLC snapshot applied to every read the transaction performs; zero means latest. | The read timestamp is a per-transaction property, so point, bucket, range, and paginated-range reads all observe the same pinned snapshot. A fixed timestamp cannot be combined with `TrackAndValidate`; Begin rejects that combination. |
| `DecisionDurability` | Whether the commit decision is best-effort or recoverable after it is installed. | `BestEffort` is the default. Choose `Durable` only for all-persistent write sets that need post-decision recovery. |
| `CoordinatorPartitionId` (embedded/raw protocol only) | The data partition whose leader hosts the session. Null (the default) hashes `CoordinatorKey`. | Set it when the transaction's data is in a key-range space: pass the partition of the first key the transaction touches, read from the range map, so registrations and the commit stay on that leader. Begin refuses an id that names no data partition with `InvalidInput`. |

`CoordinatorPartitionId` belongs to the embedded `KeyValueTransactionOptions` and the raw gRPC/REST
start request. The `Kahuna.Client` SDK's `KahunaTransactionOptions` does not expose this option;
`KahunaClient` sessions continue to use their existing coordinator keys. Embedded callers set it before
calling `IKahuna.LocateAndStartTransaction` and retain the returned handle:

```csharp
(KeyValueResponseType type, TransactionHandle handle) = await kahuna.LocateAndStartTransaction(
    new KeyValueTransactionOptions
    {
        CoordinatorKey = "orders|tx/" + Guid.NewGuid().ToString("N"),
        CoordinatorPartitionId = partitionId
    }, cancellationToken);

if (type != KeyValueResponseType.Set)
    throw new InvalidOperationException($"Transaction start refused: {type}");
```

Here `partitionId` is an existing data partition obtained from the range map. Use
`handle.CoordinatorKey` on later calls, including registered operations; it can differ from the key
supplied at start. See the handle and upgrade rules below.

`DecisionDurability` and `KeyValueDurability` answer different questions. The first controls recovery
of the transaction decision; the second controls whether an individual value is persistent or
ephemeral. Durable decision mode rejects a transaction that confirmed any ephemeral modification.

---

## 3. The transaction handle

Every transaction has one canonical `TransactionHandle`:

```text
TransactionHandle
  TransactionId      globally unique HLC identity
  CoordinatorKey     routes the live in-memory session
  RecordAnchorKey    optional route to a durable decision
```

The two keys have deliberately different jobs:

- **`CoordinatorKey`** is created at Begin and remains stable for the session. Routing it finds the
  data-partition leader that owns the live `TransactionContext`.
- **`RecordAnchorKey`** is assigned exactly once, when the coordinator folds the first confirmed
  persistent modified key into the working set. It places the canonical transaction record and routes a
  consult of it after the live session is gone.

By default the coordinator key is routed by the hash placement rule, so a key inside a table's
placement group puts the session on that table's hash-routed leader. A key-range table lives on its
range descriptor's partition instead, which no key string names reliably. For that case Begin takes
`CoordinatorPartitionId`, and the returned handle carries a **pinned** coordinator key of the form
`"\u0001p/{partition}/{key}"` (`CoordinatorKeys.Pin`). Callers must send the handle's
`CoordinatorKey`, not the key they passed to Begin, on every later operation, commit, and rollback.
`TransactionHandle.CoordinatorPartitionId` reads the partition back. The partition is fixed for the
life of the session: a split or a move of the caller's range does not move the session, because the
pinned key never consults the range map. The gRPC and REST start responses return the pinned key in
`CoordinatorKey`. A node that predates pinning hashes the pinned key as a plain key. Its commit and
rollback still reach the session through the owner check and the peer probe, but it refuses
operation registrations for the session. Set `CoordinatorPartitionId` only after every node in the
cluster runs a version that reads pinned keys. A handle without a pinned key keeps the hash rule on
every version.

The anchor is a logical user key used for placement; the canonical record itself is internal metadata
and is never written into the user key/value namespace. For a batch, successful modifications are
folded in canonical request order so the chosen anchor is deterministic. Failed conditional writes,
read-only transactions, and ephemeral-only changes do not create an anchor.

### Record anchor on write answers

The answer of each registered write (set, compare-and-set, delete, extend, batch set and batch delete)
carries the record anchor that the coordinator holds after it folded that write. The answer of the first
confirmed persistent write carries the key of that write. Each later answer of the transaction carries the
same key, because the coordinator assigns the anchor one time. The coordinator already returns the anchor
with the acknowledgement of each completion, so the answer adds no round trip.

| Surface | Where the anchor is |
|---|---|
| `IKahuna` single-key writes | `KeyValueWriteAnswer.RecordAnchorKey` |
| `IKahuna` batch writes | `RecordAnchorKey` of each response item; every item of one answer has the same string |
| gRPC | The optional field `RecordAnchorKey` of the set, delete, extend and batch delete responses |
| REST | The JSON property `recordAnchorKey` of the same responses, absent when there is no anchor |
| .NET SDK | `KahunaTransactionSession.RecordAnchorKey` and `KahunaTransactionSession.Handle` |

`KeyValueWriteAnswer` deconstructs to the `(type, revision, lastModified)` triple that a write answered
before, and converts to and from that tuple. A caller that reads `Item1` of the answer must read `Type`.

An answer has no anchor in these cases:

- The transaction has no confirmed persistent write: the writes before it were ephemeral, or their
  conditions failed. A write that is not applied never gives its own key as the anchor.
- The coordinator did not acknowledge the completion, and the write answers `MustRetry`. The retry with the
  same operation ID answers the anchor. For a batch that the node completed after that first answer, the
  retry answers `MustRetry` on every item again, because a completed batch is not applied a second time, and
  the items carry the anchor.
- The write is not part of an interactive transaction (no coordinator key and no operation ID).
- The registration was refused (`Aborted`, `MustRetry`, `TransactionMutationLimitReached`, `Errored`).
- The batch set of the gRPC and REST APIs carries no operation ID, so it is not a registered write.

A caller that can outlive the session node must put the anchor of the first answer that has one on the
handle that it sends with `Commit` and `Rollback`. The .NET session does this: it takes the anchor from the
first write answer that carries one, or from the commit answer, and it does not replace that value. A commit
with an anchored handle reaches the canonical record after the coordinator session is gone. A commit with a
handle that has no anchor cannot (see
[Resolving a commit after the session is gone](#resolving-a-commit-after-the-session-is-gone)).

---

## 4. How an operation becomes part of the transaction

Each registered operation has a 128-bit `TransactionOperationId` and a structured declaration. The
declaration includes an `OperationKind` plus a 128-bit xxHash (`XxHash128`) digest of all inputs that
define the operation.
Fields are length-prefixed before hashing, which keeps different field boundaries unambiguous.

The operation follows this path:

```text
client / caller
      │
      │  handle + operation id + declaration
      ▼
coordinator: BeginOperation
      │  New
      ▼
participant leader: execute existing key/value or lock path
      │
      │  response + confirmed effects
      ▼
coordinator: CompleteOperation
      │
      ├─ cache response for duplicate registration
      ├─ fold effects into the working set
      └─ acknowledge completion, with the record anchor
```

`BeginOperation` is atomic with the finalize fence. Its outcomes mean:

| Outcome | Meaning |
|---|---|
| `New` | This declaration has not run; the participant may execute it. |
| `AlreadyPending` | The same declaration is already in flight. A retained participant result may be used to finish its completion; otherwise return `MustRetry`. |
| `AlreadyCompleted` | Return the cached response without applying the effect again. |
| `RejectedSessionClosed` | Finalization or reaping already closed the session; do not touch participant state. |
| `RejectedDuplicate` | The operation ID was reused with a different kind or digest. |
| `RejectedCapacity` | The session already has the maximum number of pending operations. |

The .NET session creates an operation ID for each SDK call. The communication layer may retry that
call with the same request. A custom protocol client that retries a logical operation must retain and
reuse its operation ID; creating a new ID describes new work.

### Reads sent whole to one leader

A registered `GET` or `EXISTS` of one key has three steps: the registration, the read and the completion.
On a node that leads neither the coordinator partition nor the key, each step is a call to another node.

When one other node leads both, the first node sends the whole read there in one call. That node registers
the read, runs it and completes it. The path applies when all of these are true:

- the node does not hold the session;
- the request came from a client or an embedded caller, and not from another node;
- this node knows the leader of both partitions, and it is the same other node;
- this node does not keep the result of an earlier attempt with the same operation ID;
- the read floor of the transaction permits it (see the
  [read floor](transaction-read-and-lock-semantics-guide.md#read-floor)).

The receiver finds the leaders again and confirms its own leadership, so a wrong belief of the sender costs
more calls and does not change the answer. The receiver is the participant and the only node that completes
the operation. When its answer is lost, the sender answers `MustRetry` and has nothing to release. A retry
with the same operation ID finds a completed operation, reads again and records nothing new.

Batched reads and probes of a session use the three steps. The counter `kahuna.kv.read.registered_sent`
counts the reads sent whole. Its tag `floor` is `none` for a read without a read floor, `owner` when the
receiver judged the read, and `sender` when it did not.

### Confirmed effects

Only observable, confirmed effects enter the working set:

| Effect | What the coordinator records |
|---|---|
| Successful write/delete/extend | Modified key and its implicit point lock. |
| Successful batch delete | Successful modified keys in request order. |
| Point/prefix/range lock acquire | The exact held lock descriptor. |
| Explicit lock release | Removal of the matching descriptor. |
| Latest point read | Existence and base revision for cleanup and optional validation. |
| Registered scan | The returned items as point read observations; this is not predicate validation. |
| Snapshot read | No live read dependency, because it reads at a fixed historical timestamp. |

A failed conditional write or failed lock acquisition adds no successful effect. A range-lock upgrade
replaces the recorded mode for the same logical bounds instead of adding a second lock.

### The acknowledgement-loss window

There is a subtle failure window after a participant has applied an operation but before the
coordinator acknowledges `CompleteOperation`. Reapplying the operation could duplicate a mutation;
forgetting it could leave commit waiting forever.

`ParticipantOperationCache` closes the normal retry window. The participant stores the original
response and completion payload before sending completion. If that RPC is lost, it returns
`MustRetry`; a retry with the same operation ID replays completion from the cache without applying the
operation again. The cache is node-local and bounded, so it is a short-lived retry mechanism, not a
durable transaction log. The `MustRetry` answer of a write has no record anchor, because the coordinator
did not fold the write. The retry that completes it answers the anchor.

A caller can stop retrying: its deadline ends, another statement fails, or the client goes away. Then
no same-ID retry comes, and the record stays pending until the drain deadline of each commit and
rollback. So the participant also sends the completion again itself, detached from the caller:

- The first attempt is 50 ms after the refusal. The wait doubles up to 1 s, and up to 5 s after 30 s.
  Each attempt resolves the route again, so a new leader of the coordinator partition is found, and that
  leader probes its peers for the session owner.
- A completion with an effect is sent again as it is. The fold is idempotent, so the detached retry can
  run beside a same-ID retry of the caller.
- A release (a transient outcome, which the coordinator turns into a cancel) is sent again with
  `ReleaseOnceClosed` set. The coordinator applies that copy only after the session stops taking new
  operations, and answers `MustRetry` before that. An earlier copy can have cancelled the record, and the
  caller can then register the same operation ID again; a plain copy would cancel that new registration.
- The retry stops when the coordinator acknowledges the completion, when a same-ID retry of the caller
  completes it first, when the coordinator answers that no node holds the session, at the node
  shutdown, or when the transaction is older than the longest span a session can matter
  (`MaxTransactionTimeout` plus the reaper grace and the participant-effect window, by this node's
  clock and configuration). An effect that never folds stays on its participant until its lock lease
  or intent lease ends.
- A node runs at most one detached retry for each result the cache can keep, and sends at most 32 of
  them at the same time.

A session lives on the node that began it and is never created again. The leader of the coordinator
partition that holds no session for a completion asks each peer, and each peer answers for itself. When
every peer answers that it holds no session, no node does: the leader answers `SessionAbsent`, the
participant drops its kept result, and the retry stops. When a peer does not answer, the owner can be
that peer, so the leader answers `MustRetry` and the retry goes on. A release for a session that no node
holds gets the same two answers. A node outside a cluster is the only node, so there a missing session
means that no record is pending: it acknowledges a release, and refuses a completion with an effect.

A node takes a completion that arrives past the forward budget for such a probe. Only the probe arrives
that way: a node that routes a completion does not send it on once the budget is used, and answers
`MustRetry`.

### A registration with no answer

A registration that a node forwards to the coordinator can land while its answer is lost: the link is
cut at that moment, or the connection stalls after a partition heals. The coordinator then holds a
pending record, and the sender has no result to complete it with. The sender answers `MustRetry`, and
so does every retry with the same operation ID, because it reads a record of an earlier attempt and
finds nothing kept for it. Each commit and rollback of the transaction would wait for that record
until its drain deadline.

The node that sent the registration therefore releases the record. It starts the detached release that
a failed operation uses, with `ReleaseOnceClosed` set, because it cannot tell its own record from one
that a later attempt registered under the same operation ID:

- When the session has no pending record for the operation, the release is acknowledged at once. The
  registration did not land, or a later attempt completed the operation.
- While the session takes operations, the owner answers `MustRetry` and the record stays.
- When a commit or a rollback closes the session, the next copy of the release cancels the record, and
  the drain of that commit or rollback ends. The copies are at most 1 s apart in the first 30 s of the
  retry and at most 5 s apart after that.
- When no node holds the session, the release ends as any completion does.

Only the node whose send got no answer starts the release. A node above it gets an answer, and a
registration that found no leader was never sent.

---

## 5. The server-owned working set

`TransactionContext` keeps the authoritative transaction state:

- modified keys and durability;
- point, prefix, and range locks still held;
- first read observations and any observation instability;
- registered operations and pending count;
- locking, read-validation, snapshot, timeout, and decision-durability policies;
- lifecycle, current finalize attempt, 2PC state, record anchor, and staged durable mutations.

Two query shapes exist for server-side integrations:

- **`GetTransactionWorkingSet`** returns an independent copy of the current collections. It is useful
  for advisory decisions such as inspecting held range locks, but the result may become stale while
  the session still accepts operations.
- **`CloseTransaction`** enters the same fence as commit/rollback, rejects new registrations, waits
  for earlier operations to drain, and stores an immutable snapshot. Repeated closes return that same
  snapshot. This is the right API when an integration must publish or invalidate external state from
  exactly the set that will be finalized.

These are server/inter-node protocol surfaces rather than high-level methods on `KahunaClient`.
Integrations should route them with the transaction's coordinator identity and must never send a
modified working set back to commit.

---

## 6. Finalization and concurrency

Commit, rollback, close, and the abandoned-session reaper share one finalize slot per session.
Exactly one caller owns an attempt; concurrent callers wait on the same `FinalizeAttempt` and observe
the owner's result. This prevents commit and rollback from independently running over the same
mutable transaction.

The first attempt also changes the lifecycle from `AcceptingOperations` to `Finalizing`. That
transition is permanent: a retryable finalize releases the attempt slot for another finalize, but it
does not reopen the session to data operations.

Finalization proceeds in this order:

1. Close registration to new work.
2. Wait for every operation registered before the fence to complete or be safely cancelled.
3. Capture the frozen server-owned working set and record anchor.
4. Run commit or rollback from that set.
5. Perform the required cleanup.
6. Publish one outcome to the owner and all mirroring callers.
7. Retain terminal outcomes before removing the active session, so duplicate finalization never sees
   a gap between the two stores.

If the drain deadline expires, finalization returns `MustRetry`. The session stays closed, and a later
commit or rollback rejoins the same drain.

### Commit

Commit validates the enabled read policy, prepares every confirmed modified key, checks for concurrent
write intents when read validation is active, and then commits the prepared mutations. A read-only
transaction is valid and commits without a prepare round.

After a successful best-effort commit, modified-key locks were already settled by 2PC; the coordinator
then releases any remaining point/prefix/range locks and read MVCC entries. Eligible post-commit
cleanup may be detached when `AsyncRelease` is enabled.

A one-phase commit of persistent keys applies each written key on its leader before it answers, and that
apply removes the transaction's write intent and MVCC entry. The coordinator sends no release for such a
key when the apply ran on its own node. The transaction lifecycle guide, §6.9, lists what is still released.

### Rollback

Rollback does not prepare. It releases staged writes, point locks, prefix locks, range locks, and read
MVCC entries from the coordinator working set. Every cleanup item is attempted even if another item
fails. `RolledBack` is returned only after all intent-bearing releases have a positive acknowledgement;
otherwise the session remains available for another finalize attempt and returns `MustRetry`.

---

## 7. Outcomes and retries

The response type describes what the caller should do next:

| Outcome | Meaning | Caller action |
|---|---|---|
| `Committed` | The transaction reached terminal commit. | Stop; the session is complete. |
| `RolledBack` | Required rollback cleanup was acknowledged. | Stop; the session is complete. |
| `MustRetry` | This final outcome is not known yet, or transient work remains. | Retry commit/rollback with the same handle; do not add operations. |
| `Aborted` | This session reached a definite non-committing outcome. | Start a new transaction if the application wants to try the business operation again. |
| `Errored` | The handle is unknown/expired or an unexpected failure made the outcome unavailable. | Do not reinterpret it as a conflict; investigate or resolve at the application boundary. |
| `InvalidInput` | The request or policy combination is invalid. | Fix the request. |

The gRPC client retries `MustRetry` responses from start, commit, and rollback a bounded number of
times. If those retries are exhausted, it throws `KahunaException`. Inspect
`KahunaException.KeyValueErrorCode` rather than matching message text.

Terminal outcomes for live best-effort sessions are retained in memory so duplicate commit/rollback
requests can return the same answer, also through another node after the coordinator partition changed leader. This
is a bounded idempotency window in the memory of the node where the session ended, not permanent history. Once an
outcome ages out or is evicted, or that node restarts or gives no answer, a duplicate of a transaction without a
record returns unknown `Errored`, never a fabricated conflict.

---

## 8. Durable commit decisions

`DecisionDurability.Durable` finalizes an all-persistent transaction through **durable-intent 2PC** — now
the only path for a persistent commit (the manual ticket path has been retired). It does not persist the
active coordinator *session* (its live
in-memory context still lives only on the coordinator-partition leader), but every step that decides
the outcome is a replicated Raft record, so the prepared writes and the commit decision survive process
loss and are finished by recovery on the participant leaders.

Two replicated, per-partition stores carry that state:

- a **canonical transaction record** (`TransactionRecordStore`) keyed by `(TransactionId, Epoch)` — the
  single source of truth for the outcome. It moves `Undecided → Commit` or `Undecided → Abort` exactly
  once, by compare-and-set. It lives on the anchor key's data partition.
- a **prepared intent** per modified key (`PreparedIntentStore`) — the staged committed value, carried
  as an idempotent delta on that key's data partition.

The first confirmed persistent modified key is the **record anchor**, and it places the canonical
record; the modified keys' partitions carry their intents. No manual Raft proposal ticket is used on
this path.

### The finalize sequence

`DurableTransactionFinalizer` drives one transaction to a durable outcome:

1. **Initialize + prepare (one barrier).** The anchor key belongs to one of the participant partitions, so
   the canonical record's initialization (`Undecided`, freezing the commit timestamp, decision deadline and
   participant manifest) is submitted together with *that partition's* prepared intents as **one atomic
   ordered proposal**; every other partition's prepare fans out concurrently. The bundle reports two
   separate signals — whether the batch committed (is the record durable?) and whether the anchor prepare
   was acknowledged — because a committed batch whose prepare was rejected must drive a truthful abort,
   while a batch that never committed is a clean retry with nothing durable. If the anchor key routes
   outside the participant partitions, this falls back to initialize-then-prepare.
   Every partition is attempted even if one fails, because a truthful abort needs each partition's result.
2. **Prepare retry.** A prepare rejected *only* because the key still holds a predecessor's
   committed-but-unsettled intent is retried in place a bounded number of times — idempotent for the
   partitions that already prepared — **before any decision is written**, so a healthy commit is not
   aborted because the predecessor's background settlement had not caught up yet.
3. **Validate** the read set (revision comparison plus a concurrent-writer probe, read through the
   intent-aware path) — only meaningful once every prepare is durable.
4. **Decision barrier** — compare-and-set the canonical record: `Commit` only when every prepare is
   durable **and** validation passed; otherwise drive an abort with the appropriate class. An unresolved
   proposal remains `MustRetry`; a canonical terminal abort is reported as `Aborted`.
5. **Resolve** — on commit, let the settlement apply install the values (`DurableMaterializeOnResolve`,
   the default), or install them through materialization records and then settle the intents. On abort,
   clear staged write intent/MVCC before settling. Settlement resolves and removes intents in one delta.
   See the [durable settlement guide](durable-settlement-guide.md) for encoding, persistence and upgrade
   requirements.

The decision compare-and-set is the point of no return. Because the record is the single authority, the
finalizer reports whatever the record became after apply — a concurrent recovery abort can win
the race in the log — not what this attempt requested.

### The decision deadline

Each finalize freezes a **decision deadline** = commit timestamp + a margin derived as
`clamp(DurableDecisionDeadlineMultiplier × max(observed-finalize-p99, observed-per-intent-p99 × intents),
floor, ceiling)`. Both p99s are rolling estimates of real finalize latency (measured with a monotonic
stopwatch — a local duration, not a distributed event), so the deadline tracks load instead of a fixed
guess: too small spuriously aborts slow-but-alive coordinators, too large delays recovery of dead ones.
The per-intent term sizes the margin by the manifest of *this* finalize, so a bulk write after a stream
of small commits is not held to a margin those commits sized; it is fed by finalizes of 64 or more
intents, and by every finalize until one of those is in the window. The estimates are live from the
first sample; before it the floor applies.

A commit attempt whose HLC has passed the frozen deadline is rejected by the record state machine;
that rejection increments `kahuna.durable_tx.late_commit_rejections` and logs a warning naming the
transaction, its intent count and how late the attempt was. The finalizer then drives the
presumed-abort CAS itself and reports the canonical winner: `Aborted` with class `PresumedAbort` (refusal
class `DecisionDeadline`), or `Committed` if a prior commit already applied. It does not leave a
permanently expired finalize in a retry loop. A rising rejection rate means the deadline is too tight for
current latency.

The deadline is a **lease** a live coordinator renews. A finalize inside a productive wait — a prepare
refused only by predecessors whose records are already decided and whose intents are still settling, or
a prepare and validation that consumed most of the margin — proposes an `ExtendDecisionDeadlineCommand`
on the record, moving the deadline to now plus the frozen margin. The state machine accepts it only while
the lease is still held (the attempt HLC has not passed the current deadline) and only forward; a
terminal record rejects it. A renewal is sent only when less than half of the lease remains, and each
attempt may renew at most `DurableDecisionDeadlineMaxExtensions` times. The check runs between the prepare
loop's rounds and, while the first prepare barrier, a helping pass, a re-prepare or a late validation is in
flight, every quarter of the lease in wall-clock time, so one long step cannot let the lease lapse. A due
renewal that could not be replicated is sent again at once while the lease holds (25 ms apart, at most 64
times), and the write scheduler never releases a terminal-class submission for queue age, so a renewal that
queued behind a saturated partition is proposed rather than dropped. The recovery sweep reads the deadline
off the record, so a renewed record waits. `kahuna.durable_tx.deadline_extensions{outcome}` counts renewals
as `extended`, `record_terminal`, `unavailable`, `lapsed` or `budget_spent`; a resend counts again.

The prepare retry loop uses the same lease. The helping pass reports whether the holders of a refused key
are decided or still undecided; it runs on the leader of the refused partition, which need not be the node that
finalizes the transaction. Decided holders are settlement lag, bounded by the (renewed) deadline. A
lease that still lapses with renewal on records the abort with class `RetryableFailure` and refusal class
`SettlementLag`, naming the rounds, renewals and holders (`prepare_retry_loops{outcome=deadline_lapsed}`);
with renewal off the attempt answers `MustRetry` with refusal class `SettlementLag` and leaves the
conclusion to the record fence. An undecided holder is a live conflict, bounded by eight rounds, after
which the abort is recorded with refusal class `PrepareExhausted` and a warning.

### Abort classification

`Aborted` includes conflict aborts, lost locks and stagings (class `LostExclusion`), and canonical
terminal aborts such as `PresumedAbort` and `SessionLost` (the abort record of a session that no node
answered for). The reason distinguishes `Transaction conflict`, `Lost lock: …`,
`Lost staging: …`, and `Transaction aborted: …`. A script answers a `LostExclusion` abort as `MustRetry`
instead, because a re-run of the script is a new transaction.
Start a new transaction after an abort. `MustRetry` means the finalize has not established a terminal
outcome; it can already have durable initialization and prepares, so retry finalize with the same
identity rather than assuming nothing happened.

The coordinator checks staging continuity before commit. A restaged set/delete must advance exactly
one revision beyond the previous staged mutation, an extend must retain it, and a registered point read
of a staged key must report its staged revision. A leader change can discard participant-local staging
before prepare; a broken chain then refuses commit with `Aborted` instead of silently dropping an earlier
write. Point locks also contribute their observed committed base to the read set, so losing an exclusion
does not authorize committing a value computed from a stale base.

### Settlement timing

Resolution runs **deferred (in the background) by default**: `DurableDeferredSettlement` defaults to
`true` on both `KahunaConfiguration` and `EmbeddedKahunaOptions`. The finalizer returns as soon as the
**decision record is durable**, and materialize + settle run on a background task — so the client-visible
commit point is the durable decision and settlement is off the commit critical path.

This is safe because the cross-node canonical-record lookup now exists: a read (or a scan, or a write)
that meets a committed-but-unmaterialized foreign intent resolves it against the canonical record —
locally, or routed to the anchor-partition leader — instead of serving the stale prior value. Setting the
flag to `false` restores fully synchronous settlement, where a committed value is materialized into
visible MVCC before the caller gets `Committed`.

Either way the canonical decision is already durable before the caller is told anything, so recovery on
the participant leaders finishes any settlement a lost background run would have dropped.

> For the mechanics of that window — what lingers, how each operation resolves it, and the routed
> decision lookup — see **`transaction-lifecycle-guide.md` §8**.

### Recovery

Every node runs a `PreparedIntentRecoveryActor` that periodically sweeps the **prepared intents on the
partitions it currently leads** (`DurableTransactionRecovery`). For each unresolved intent past its
recovery deadline it looks up the transaction's canonical record and:

- record says `Commit` → materialize the value, then settle the intent;
- record says `Abort` → discard, then settle the intent;
- record `Undecided` but still within its decision deadline → leave it; the coordinator may still be
  finalizing;
- record `Staged` (see the staged commit in the
  [lifecycle guide](transaction-lifecycle-guide.md#632-the-staged-commit-over-several-partitions)) past its deadline →
  ask the participants, and record the commit when each of them accepted its prepare, or the abort when a prepare is
  not there;
- record `Undecided` past its deadline, or **no record within the outcome-retention horizon** → drive an
  idempotent presumed-abort at the anchor, then resolve to the canonical winner;
- **no record past the retention horizon** → use a matching completion receipt as commit proof. Without
  one, hold the intent; never guess that a reclaimed record means abort. Replica cross-checks can detect
  divergence and trigger containment/re-seeding. See the
  [lifecycle guide](transaction-lifecycle-guide.md#67-record-less-intents-past-the-retention-horizon).

Recovery never guesses an outcome and never resolves an intent whose record is undecided but still
inside its window. The request path and recovery may race; initialize, prepare, decide, materialize, and
settle are all idempotent, so correctness does not depend on choosing a winner. A deadline-expiry abort
that wins increments `deadline_expiry_aborts`.

### Resolving a commit after the session is gone

A `Commit` or a `Rollback` can arrive for a transaction whose session is gone: the session was reclaimed, or
it lived on a node that failed. The node where the session ended answers from its retained terminal-outcome window,
also when it no longer leads the coordinator partition. Otherwise the coordinator reads the canonical record through
the `RecordAnchorKey` of the handle. A transaction with a persistent write commits only through that record, so the
record is the outcome.

| State at the anchor | `Commit` answers | `Rollback` answers |
|---|---|---|
| Commit record | `Committed`, with the commit timestamp of the record | `Committed` |
| Abort record of a lost session | `Aborted`, class `SessionLost` | `RolledBack` |
| Abort record of another class | `Aborted`, with the class of the record | `Aborted` |
| Undecided record inside its decision deadline | `MustRetry`, class `Unresolved` | `MustRetry` |
| Undecided record past its decision deadline | The node aborts the record with class `PresumedAbort`, then answers from the record | The same |
| Staged record inside its decision deadline | `MustRetry`, class `Unresolved` | `MustRetry` |
| Staged record past its decision deadline | The node asks each participant for its prepare, records the commit or the abort that the answers prove, then answers from the record | The same |
| No record | The presumed abort below | The same |
| The leader of the anchor partition is not known | `MustRetry`, class `Unresolved` | `MustRetry` |
| The handle has no anchor, and no node that answered retains the outcome | `Errored`, class `UnknownTransaction` | `Errored` |

A rollback that answers `Committed` reports that the transaction committed: a commit request preceded the
rollback, and its decision was first in the log. The gRPC client throws `KahunaException` with
`KeyValueErrorCode` set to `Committed` for it.

An undecided record past its decision deadline can have no prepared intent, when the coordinator failed after
the initialization and before the first prepare. The recovery sweep finds a record through a prepared intent,
so it does not reach such a record. The commit or the rollback that reads the record aborts it.

A handle with no anchor has no route to a record. The transaction made no persistent write, or the caller
did not keep the anchor. The answer of each write carries the anchor from the first confirmed persistent
write on (see [Record anchor on write answers](#record-anchor-on-write-answers)). Put it on the handle of
each commit and rollback, so the call can be resolved after the session node fails.

#### Presumed abort of a lost session

A handle with an anchor and no record has two causes: the session did not begin its commit, or the proposals
of its commit are not in the log yet. The node that leads the coordinator partition first asks its peers who
holds the session, and offers the call to that peer (section 6.6 of the
[transaction lifecycle guide](transaction-lifecycle-guide.md)). When no peer serves the call and the anchor
holds no record, that node does these steps:

1. It reads the range of the anchor and the generation of that range.
2. It compares the age of the transaction id with the absence window, on its HLC. An older transaction
   answers `MustRetry` with class `Unresolved`, and the node proposes nothing.
3. When a peer held the session and did not finish the call, it asks the peers again. One peer that still
   holds the session stops the procedure with `MustRetry`, class `Unresolved`: that peer can still finish the
   call. A peer that does not answer within 2 seconds counts as a peer that does not hold the session.
4. It proposes an abort to the log of the anchor partition, fenced at the generation from step 1. The abort
   applies only when the log holds no record of the transaction. It leaves an abort record of class
   `SessionLost` that carries no manifest.
5. It reads the record that the log holds after the proposal and answers from that record.

The abort and a finalize of the lost session go through the log of the same partition, so the first of them
in the log decides:

- The abort is first. The record refuses the initialization and the commit of the finalize, whatever
  manifest they carry. The finalize ends as `Aborted` with class `SessionLost`, and its prepared intents are
  rolled back.
- The initialization is first. The abort changes nothing, and the answer is the one of the table for the
  record that exists.

Each replica tests the age of the transaction again when it applies the abort, against the time of the log
entry. A proposal that reaches the log after the absence window creates no record on any replica.

**The absence window.** The absence of a record proves that the transaction did not commit only while
retention cannot have removed a commit record. Retention removes a commit record no sooner than
`TransactionOutcomeRetentionTtl` after its decision, or `DurableRecordRetentionFloor` when a record budget is
on and the floor is shorter. The absence window is that value, counted from the transaction id: 90 seconds
with the default settings. A transaction whose session is lost when the transaction is older than the window
keeps `MustRetry` with class `Unresolved` on every retry. Report it as indeterminate when the retries end; do
not report it as not committed. A value of zero or less for `TransactionOutcomeRetentionTtl` turns retention
by age off, and the window then has no limit.

**Retention of the abort record.** The abort record must outlive every finalize of the lost session. A
session freezes no commit timestamp later than `MaxTransactionTimeout` plus 30 seconds after its start: a
commit that mints a later timestamp is refused with `Aborted`, class `SessionExpired`, and proposes nothing.
A commit is refused after its decision deadline, which is at most `DurableDecisionDeadlineCeilingMs` after
the commit timestamp. The retention time of the abort record counts from the sum of the two, and neither the
TTL nor a record budget removes the record sooner. With the default settings, that time is 390 seconds after
the start of the transaction. The record then stays for the TTL, or for `DurableRecordRetentionFloor` when a
record budget is exceeded.

**Liveness cost.** A node that the leader of the coordinator partition cannot reach looks the same as a
failed node. A network partition between the two can abort a session that was able to commit. The abort
record decides: the commit on the session node answers `Aborted` with class `SessionLost`, and the caller
starts a new transaction. No data is lost and no two callers get different outcomes.

A caller of the transaction is not the only one that can cause this. A request of another transaction that meets a
claimed write intent of the session starts a check of that session. The check writes the same abort when the session
node gives no answer
([§6.6.1](transaction-lifecycle-guide.md#661-commit-or-rollback-of-a-lost-session), *Claimed intents of a lost
session*).

**A session that survives its abort.** A node that is cut off holds the session through the partition, and
no caller tells it of the abort: the caller got its answer from the record. The session would keep its locks
until its timeout, and a lock with no lease refuses every other transaction on its key for that long. So each
node reads the record at the anchor of its own idle sessions and ends a session whose record is an abort:

- A session is read when it has an anchor, no commit, rollback or reap owns it, and no operation was
  registered, completed or cancelled for 5 seconds.
- A pass runs every 5 seconds, or every `CollectionInterval` when that is shorter. It reads at most 64
  sessions, together, within 3 seconds.
- The wait before the next read of one session doubles from 5 seconds up to 60, so a session that its caller
  keeps open and idle costs one read a minute. An operation starts the wait over.
- A read that gets no answer, as on a node that is cut off, is made again at the next pass.
- An abort record ends the session as the reaper ends an abandoned one: the working set is released, and the
  outcome is kept for a later commit or rollback of the caller. A read that finds no record, an undecided
  one or a commit changes nothing.

Such a session ends within about 10 seconds of the node being able to read the record, however long the
node was cut off: up to 5 seconds until the next pass, and a read of up to 3 seconds that began before.
`kahuna.transactions.sessions_ended_by_anchor_abort` counts them, and each one logs a warning. A session
with no anchor has no record and is left to the reaper.

**Abort records for handles without a session.** The node cannot tell a lost session from a handle that had
no session. A commit for a fabricated handle with a recent transaction id and an anchor also writes an abort
record, which stays for the retention time above.

**Setting.** `LostSessionPresumedAbort` (`--lost-session-presumed-abort`, default on) controls both aborts
that this section describes. When it is off, a commit or a rollback with no session and no record answers
`MustRetry`, and an undecided record waits for recovery. Keep it off during a rolling upgrade from a build
that does not have the setting: a node of that build does not test the age of the transaction when it
applies the abort.

**Reasons.** The `Reason` of the answer names the state:

| Answer | Reason |
|---|---|
| `Aborted`, `SessionLost` | `The session was lost before a decision; the transaction was aborted at its record anchor` |
| `Aborted`, another class | `Outcome consulted from the canonical record after the session was lost` |
| `MustRetry`, undecided record | `The session was lost and the record is undecided; recovery or a retry ends it at its decision deadline` |
| `MustRetry`, undecided record past its deadline, abort not recorded | `The session was lost and the record is undecided past its decision deadline; the abort could not be recorded` |
| `MustRetry`, anchor leader not known | `The session was lost and the leader of the record anchor partition cannot be resolved` |
| `MustRetry`, no record, older than the window | `The session was lost and no record exists at the anchor; the transaction is older than the record retention window, so the outcome cannot be proven` |
| `MustRetry`, no record, a peer holds the session | `No record exists at the anchor and another node holds the session; that node did not finish the call` |
| `MustRetry`, no record, abort not recorded | `The session was lost and no record exists at the anchor; the abort could not be recorded` |
| `MustRetry`, no record, the node did not search for the session | `The session was lost and no record exists at the anchor; this node cannot prove that no node holds the session` |

**Counters.** `kahuna.durable_tx.lost_session_aborts` counts the aborts that a node proposed, tagged by
`cause` (`no_record`, `deadline`) and by `outcome`, the decision of the record after the proposal
(`aborted`, `committed`, `undecided`, `not_recorded`). `kahuna.durable_tx.lost_session_abort_skips` counts
the calls with no session and no record that proposed nothing, tagged by `reason` (`outside_window`,
`peer_holds_session`). `kahuna.durable_tx.session_lifespan_refusals` counts the commits refused with
`SessionExpired`.

Bound the retries of `MustRetry`. Report an outcome that stays unresolved as indeterminate; retry exhaustion
does not prove that no commit happened.

### Completion receipts

When an intent materializes, the participant records a `CompletionReceipt` at the same applied log index:
the key/value materialization record by default, or the materializing settlement when enabled.
A duplicate commit or a recovery re-drive can consult that receipt after the original MVCC entry and
write intent are gone, including after replication or restart, to recognize an "already committed"
without reapplying. A receipt lookup validates the full immutable identity — transaction, key, and
durability — so a persistent receipt never satisfies an ephemeral request for the same logical key, and
vice versa. Receipts are reconstructed by materialization/settlement replay and snapshotted before WAL
retention advances, and are not count-evicted.

Range split and merge hand off completion receipts to the destination partition as part of the
pre-cutover handoff, **replicated onto the destination partition's Raft log** so every replica holds
them and the handoff **gates cutover** — a split or merge aborts before cutover rather than retire the
source range with an outstanding receipt lost. Range-lock transfer is separate and best-effort (locks
are in-memory, non-replicated actor state); only the correctness metadata gates cutover.

### Durable mode limits

Durable mode has clear boundaries:

- The active in-memory **session** is not persisted: if its owning process is lost, the session and
  its acquired-lock set are gone. A leadership change alone leaves the session on its original node;
  finalize routes its durable work to the current participant leaders. A committed transaction is still
  resolvable from its canonical record; an undecided one is presumed-aborted by recovery after its deadline.
- **Ephemeral** modified keys are rejected: neither the value nor a receipt can survive process loss, so
  a durable transaction that modified an ephemeral key is aborted before any intent is staged. A durable
  transaction with modifications must also have an anchor.
- A read-only transaction creates no record and needs no recovery.
- An anchor-routed lookup can recover a **durable outcome**, not the session's staged but unprepared
  operations, lock set, or read pins. If the leader of the anchor partition is not known, the outcome
  remains `MustRetry`. If the record is absent and no node holds the session, the transaction is aborted at
  its anchor while it is younger than the absence window (*Presumed abort of a lost session*). A handle
  without an anchor remains unknown `Errored`.

Unlike the retired manual ticket path (whose prepare state lived only in the participant leader's memory), a
prepared intent is *durable* here: a participant leader change after prepare does not lose the staged value,
so recovery on the new leader can still commit or abort it from the canonical record.

---

## 9. Abandoned sessions and retention

`TransactionReaperActor` periodically asks the coordinator to reclaim sessions whose callers never
committed or rolled back. Deadlines use the cluster HLC rather than wall-clock ordering.

The reaper waits for the transaction timeout plus a 15-second grace period. If an operation is still
pending, it adds another 15 seconds so a dispatched participant effect has time to expire before the
session is removed.

The same actor also ends, on a shorter timer, the sessions whose transaction another node aborted at its
record anchor (section 8, "A session that survives its abort"). It does not wait for the session timeout.

The shorter timer (every 5 seconds) also reaps a session whose caller left a commit or a rollback without an
outcome:

- A commit or a rollback that answers `MustRetry` and keeps an unresolved durable finalize
  (`UnresolvedDurableFinalize`) records the time of that answer on the node clock. A new commit or rollback
  of the session clears the time.
- When no commit or rollback of the session arrives for `AbandonedFinalizeGraceMs` (15 seconds by default),
  the timer reaps the session through the same path as the timeout reaper (`ReapSession`). The reap fences
  the unresolved finalize through the record: it writes an abort when no record exists, and it answers
  `Committed` when a stalled commit won.
- A later commit or rollback of the caller gets the retained outcome, or the answer from the record
  (section 8, "Resolving a commit after the session is gone").

Without this reap, the commit keeps the write intents that it claimed (`HeldForCommit`) until the timeout
reaper runs: the transaction timeout, plus 15 seconds, at the next sweep of `CollectionInterval`. A claimed
intent ignores its lease, so its key stays blocked for that time. The grace is longer than the resend
interval of the known clients: Kahuna.Client sends a `MustRetry` commit again within about 50 ms, and CamusDB
pauses at most 5 seconds between attempts. A commit refused before its finalize is marked unresolved, such as
a refusal for a quiesced range, records no time, and the lease of its staged intents bounds it.
`kahuna.transactions.abandoned_finalize_reaps` counts the reaps, and a warning line names the transaction,
its anchor and the grace. `AbandonedFinalizeGraceMs = 0` turns the reap off, and the timeout reaper then ends
such a session.

When the node of the session is lost after the claim, no session remains to reap. The orphan check on the
leader of each claimed key then reads the record at the anchor, writes the abort of a lost session when no
record exists, and drops the claim only on an abort record. The node can stay down: a node that gives no answer
does not stop this check. A node that is alive and gives no answer in 2 seconds is treated in the same way, and its
commit is aborted unless it reached the log of the anchor first. The rules are in the transaction lifecycle guide,
[§6.6.1](transaction-lifecycle-guide.md#661-commit-or-rollback-of-a-lost-session), *Claimed intents of a lost
session*.

When the deadline passes, the reaper claims the same finalize slot as explicit finalization:

- A session with no unresolved operation is rolled back from its confirmed working set.
- If mandatory cleanup returns a transient result, the session stays in `Reaping` and a later sweep
  retries it.
- If an operation is still unresolved after the extended deadline, the session expires with unknown
  `Errored` rather than falsely claiming `RolledBack`. A late completion finds no coordinator session,
  receives no success acknowledgement, and its participant intent eventually expires.
- A durable session whose canonical record is already committed is never rolled back by the reaper. Its
  outcome is resolvable from the record; the prepared intents are settled by the intent-recovery sweep.

### Range-lock lease renewal and leader change

On the same periodic tick, the coordinator renews the range locks held by its live sessions. Renewal is
entirely server-side — there is no client heartbeat. Each sweep re-acquires every range lock in a
session's confirmed working set with a fresh TTL (`RangeLockRenewalTtlMs`, derived from
`CollectionInterval`), so callers need no client heartbeat for routine renewal. Successful renewal refreshes the TTL;
a live session alone does not guarantee that every renewal succeeds.

Range locks and their write intents are in-memory state on the **range-lock partition leader**;
they are not reconstructed from Raft on promotion. The session and its acquired-lock set remain on
the **original coordinator node**, rather than migrating with coordinator-partition leadership.
A leadership change alone does not remove that session. Renewal routes each acquire to the current
range-lock leader and can re-establish the lock if the session remains reachable.

Renewal is **best-effort**, not continuous exclusion across failover. Scheduling delays, denied
re-acquires, transport failures or a participant leader change can leave an unlocked interval.
Losing the original coordinator process loses the in-memory session and stops renewal; locks then
lapse or are purged on leadership loss. The leader of the range drops a lock that the session marked before its
lease ends, when the lock refuses another transaction and no node holds the session. The rules are in the
transaction lifecycle guide, [§6.10](transaction-lifecycle-guide.md#610-locks-of-an-ended-session), *Range locks
of a lost session*. Finalize read-set validation, point-lock base validation and
staging-continuity checks remain the backstops. Depending on the failure, operations can answer
`MustRetry`, or finalize can return a terminal `Aborted` conflict / `Lost staging`; a missing lock
alone is not a promise of one particular outcome. Replicated prepares and canonical decisions remain
recoverable independently of the session.

Two details keep the sweep well-behaved. It runs under a self-imposed deadline (half the renewal TTL) with
bounded concurrency and passes that deadline into each acquire, so one slow or stuck participant is
cancelled at the budget instead of making the whole sweep — and therefore the reaper tick — as slow as the
slowest RPC. And renewal continues through a finalize drain: a `Finalizing` session whose in-flight
operations are still draining keeps renewing its locks, and renewal stops only once cleanup atomically
takes ownership of the lock set, so the transition into finalization does not itself stop renewal before cleanup takes over.

### Relevant bounds

| Setting or limit | Default | Purpose |
|---|---:|---|
| `TransactionOutcomeRetentionMax` | 10,000 | Maximum retained terminal outcomes (exact at rest; exceeded only by the finalizes in flight); a non-positive value disables best-effort outcome retention. Independent of the durable-decision admission budget. |
| `DurableDecisionOutstandingMax` | 100,000 | Strict maximum **outstanding** (undecided) canonical transaction records this node admits; a non-positive value disables the bound. Decided records do not count against it. |
| `DurableDecisionDeadlineFloorMs` | 5,000 | Lower clamp on the per-transaction decision-deadline margin, and the value used before the estimator's first sample. |
| `DurableDecisionDeadlineCeilingMs` | 60,000 | Upper clamp on the decision-deadline margin, capping how long a dead coordinator's undecided record can block recovery. Must be ≥ the floor. |
| `DurableDecisionDeadlineMultiplier` | 4 | Multiplier applied to the observed finalize cost — the total p99, or the per-intent p99 × the manifest size, whichever is larger — before clamping to the floor/ceiling. |
| `DurableDecisionDeadlineMaxExtensions` | 8 | How many times one finalize attempt may renew its decision-deadline lease while it waits productively (settlement lag of a decided predecessor, or a validation that consumed most of the margin). 0 disables renewal; run with 0 during a mixed-version rollout, because an older node cannot decode the renewal transition. |
| `TransactionOutcomeRetentionTtl` | 5 minutes | Age window for terminal outcomes; a non-positive value disables age-based removal. Also the retention window of the durable-2PC canonical records and the completion receipts they release — see the memory budget below, which makes that window yield. |
| `DurableRecordRetentionMax` | 200,000 | Memory budget for the durable-2PC metadata resident on a node, as a count of canonical transaction records. Above it the retention sweep reclaims the oldest terminal records **before** their TTL, down to 90% of the budget, each anchor leader taking its proportional share. A non-positive value disables the count budget. |
| `DurableRecordRetentionMaxBytes` | 256 MiB | The same budget as an estimated heap byte size of resident records plus completion receipts (reported by the `kahuna.durable_tx.resident_record_bytes` / `resident_receipt_bytes` gauges). A non-positive value disables the byte budget. |
| `DurableRecordRetentionHeapPressure` | 0.85 | Managed-heap load above which every terminal record older than the floor is reclaimed at once and the receipt backstop runs at the floor: the last-resort valve for budgets sized wrong for the node's heap. A non-positive value disables it. |
| `DurableRetainedStateHeapShare` | 0.4 | Share of the managed heap limit above which the node warns that its retained transaction state (resident records, completion receipts, and the committed-head ledger with its settled identities) is too large for its heap. The node checks it a few seconds after start and on each maintenance tick, and reports the ratio on `kahuna.durable_tx.retained_state_heap_share`. It changes no retention. A non-positive value disables the warning. |
| `DurableRecordRetentionFloor` | 90 seconds | Age below which no terminal record is reclaimed early, whatever the budgets say. It is the retention horizon prepared-intent recovery reasons with whenever a budget is enabled, so it is raised (with a warning) to at least `DurableDecisionDeadlineCeilingMs` + 2 × `DurableMaintenanceInterval`. At a steady commit rate a node retains at least rate × floor records, so size the floor for the heap. |
| `AbandonedFinalizeGraceMs` | 15 seconds | Time after a `MustRetry` commit or rollback with an unresolved durable finalize, with no new commit or rollback, after which the 5-second reaper pass reaps the session (`--abandoned-finalize-grace-ms`). 0 turns the reap off, and a negative value is refused. |
| `LostSessionPresumedAbort` | on | Lets a commit or a rollback with no session end the transaction through its record: an abort record when the anchor holds no record and no node holds the session, and an abort of an undecided record past its decision deadline. See *Presumed abort of a lost session*. Keep it off during a rolling upgrade from a build that does not have the setting. |
| `DurableStagedCommit` | off | Answers a commit over several partitions after one durable round, and writes its decision after the answer (`--durable-staged-commit`). It needs `OnePhaseApplyTimeValidation`. Turn it on only after every node runs a build that applies the staged state. See the staged commit in the [lifecycle guide](transaction-lifecycle-guide.md#632-the-staged-commit-over-several-partitions). |
| `DurableMaintenanceInterval` | 5 seconds | Tick interval of prepared-intent recovery and the record retention sweep. Clamped to `CollectionInterval`; a non-positive value uses it. |
| `CollectionInterval` | 60 seconds | Tick interval for the transaction reaper and the completion-receipt age backstop; the ceiling of `DurableMaintenanceInterval`. |
| Pending operations per session | 4,096 | Fixed safety bound on *in-flight* operations; additional registrations receive `RejectedCapacity` (transient — a completion frees a pending slot, so the caller retries in place). |
| Total operations per session | 65,536 | Fixed bound on *retained* operation records (pending **plus** completed). Completed records are never evicted — they stay for duplicate-response replay — so this counter only rises within a session and the rejection is terminal: registrations beyond it receive `RejectedSessionBudget`, surfaced as `Aborted` (retry as a new transaction, never `MustRetry`). A non-positive value disables the bound. |
| Participant in-doubt results | 8,192 per node | Fixed bound for normal acknowledgement-loss recovery. |
| Participant finalize retries | 20 retries, 250 ms apart | Fixed retry window used while committing or rolling back prepared participants. |

Durable admission is bounded by `DurableDecisionOutstandingMax`, counted over **outstanding**
(undecided) canonical records only — decided records held for the idempotency window are evictable
retention and never consume admission budget, so retained outcomes do not throttle steady durable
throughput. A new durable transaction reserves one slot before prepare; when the budget is full it is
rejected before prepare, and the coordinator never evicts recovery state to make room. This budget is
deliberately independent of `TransactionOutcomeRetentionMax` (the best-effort terminal-outcome cache).

Retention of the durable-2PC metadata is bounded in **memory**, not only in time. Canonical records
and completion receipts are resident on every replica, so a window bounded only by
`TransactionOutcomeRetentionTtl` grows linearly with the commit rate: at a few thousand commits per
second a five-minute window is more than a gigabyte of gen2 on every node, and the first node to run
out of heap does so inside the Raft WAL write. `DurableRecordRetentionMax` / `…MaxBytes` make the
window yield — above the budget the sweep reclaims the oldest terminal records ahead of their TTL,
never one younger than `DurableRecordRetentionFloor` — and `DurableRecordRetentionHeapPressure` opens
a valve that reclaims everything past the floor when the heap nears its limit. While a budget is
active the idempotency window is the floor rather than the TTL (`kahuna.durable_tx.gc_records_reclaimed_early`
counts it), and the floor is what recovery uses as the "record may have been reclaimed" horizon, so
early reclaim never turns a reclaimed commit into a presumed abort.

Being over the budget is the **steady state** at a few thousand commits per second: the commit rate
times the floor exceeds the budget, and only a configuration change alters that (under sustained load every
node sits at 1.8–1.9× the record budget, bounded by the floor). The sweep
therefore logs it sparingly — one warning when a streak starts, one reminder every ten minutes with
the current numbers and the streak's length, and one information line when the node is back under
budget — and leaves the continuous signal to the instruments: `kahuna.durable_tx.retention_over_budget`
(gauge, 1 while the last sweep found a budget exceeded), `kahuna.durable_tx.resident_records` /
`resident_record_bytes` / `resident_receipt_bytes` (what the budget compares), and
`kahuna.durable_tx.gc_budget_sweeps` (counter, tagged `outcome=reclaimed` when records past the floor
were reclaimed early, `floor_bound` when every led record was younger than the floor and nothing could
be reclaimed, `heap_pressure` when the valve opened). A steady `floor_bound` rate on followers with
`reclaimed` on the anchor leaders is the expected shape under load; alert on `retention_over_budget`
only together with a rising `resident_record_bytes`, which means the floor is not holding either.

An `OutOfMemoryException` anywhere in the process terminates it by default (`FailFastOnOutOfMemory`):
the WAL writer and every replicated apply path catch broadly, and an out-of-memory swallowed there
leaves a reachable, "healthy" replica whose WAL queue is pinned and appends nothing. With fail-fast
disabled the node reports `ready: false` with a `fatalFault` on `/v1/cluster/health` from the first
such fault on.

A checkpoint capture is the one exemption. A capture reads a store and writes a temporary file, so a
capture that runs out of memory is skipped: the partition's WAL retention floor stays where it is,
`kahuna.persistence.checkpoint_capture_out_of_memory_total` counts the capture, the node logs a
warning, and the next pass captures again. The exemption covers only the thread that runs the capture.
An out-of-memory on another thread at the same moment ends the process as before.

**Sizing the heap for the retained metadata.** The budget cannot be honoured below the floor: a node
retains at least `commit rate × DurableRecordRetentionFloor` terminal records (and their participants'
completion receipts) whatever `DurableRecordRetentionMax` says, because nothing younger than the floor
may be reclaimed early. At 4,300 committed transactions per second and the default 90-second floor that
is about 390,000 resident records against a 200,000 budget, about 240 MiB of records and receipts with
two 30-character keys in each transaction, plus the live prepared intents of the moment (about 170,000
with 256-byte values after a restart under that load, 60 MiB more) and the ledger's settled identities
of the last minute. A node restarts into that baseline before it applies a single entry, and a whole-partition snapshot install
of the same partition decodes a second copy of the records and receipts into the stores after purging
the first, so plan the managed heap limit for the baseline plus one install's allocation burst (about
ten times the snapshot's size in short-lived garbage) with headroom, or lower the floor (and the
decision-deadline ceiling it must cover) so the baseline fits.

**Retained state for each write commit a second.** Three stores grow with the write commit rate, and
their retention does not read the heap limit. The table gives Kahuna's own estimate (the
`resident_record_bytes`, `resident_receipt_bytes` and `committed_head_ledger_bytes` gauges) for a
workload with two 30-character keys in each transaction and the default floor:

| Store | Kept for | Bytes for each item | MiB for each write commit a second |
|---|---|---:|---:|
| Transaction records | `DurableRecordRetentionFloor` at least (90 s) | 296 + 88 for each key string (472) for each transaction | 0.041 |
| Completion receipts | the same time as their record | 88 for each written key | 0.015 |
| Settled identities | 60 to 75 s of commit time | 94 for each written key | 0.013 |

The sum is about 0.07 MiB for each write commit a second. The managed heap limit must be at least that
state divided by `DurableRetainedStateHeapShare`: with the default of 0.4, about 0.17 MiB of heap limit
for each write commit a second, so 6,000 write commits a second need a heap limit of about 1,040 MiB.
The records are 60% of the state, so the setting that lowers it is `DurableRecordRetentionFloor` (and
the `DurableDecisionDeadlineCeilingMs` it must cover).

**Size of the retained items.** The sizes in the table follow from how each store holds an item:

- A transaction record is an object of 176 bytes, a map entry of 72 bytes and an array of 16 bytes for
  each participant. The record stores each of its six timestamps in 16 bytes; the timestamp type of the
  clock is 24 bytes. A decided record keeps no coordinator key: the commit or abort transition clears
  it, because nothing reads the key after the decision. An undecided record keeps it.
- A completion receipt is a map entry of 88 bytes.
- A settled identity is a map entry of 64 bytes in a shard that is between half full and full, 94
  bytes on average.
- The stores of one node hold one string for a key. Each store reads the key from a log entry of its
  own, so each decodes a string of its own; before it keeps the string, it asks a cache that the three
  stores share (`SharedKeyStrings`) for the instance the node already holds. The record, the receipts,
  the settled identities and the committed heads of one transaction then hold the same string for each
  key, on a follower as on the leader. The anchor of a record is the key of one of its participants,
  and it is the same string. The cache is a table of 65,536 slots (512 KB) for each node. It can forget
  a string; a store then keeps the string it decoded, and no result changes.

The estimate counts each key string once, in the record. A receipt or a settled identity counts a key
string only when it brought the string to the node, which is the case on a node that holds the
receipts of a transaction and not its record. The heap is below the estimate when a key is written
again inside the retention window: the records of the two transactions hold one string, and the
estimate counts it for each.

`TestRetainedBytesPerTransaction` commits transactions on a running node, empties one store at a time
and reads the live heap. With keys that are written again inside the window, a node keeps 660 bytes
for each transaction with two 30-character keys (296 for the record, 164 for the receipts, 200 for the
ledger) and 1,054 bytes with four 10-character keys.

**The heap share warning.** The maintenance tick compares the sum of the three estimates with the
managed heap limit: the runtime's available memory, which is the heap hard limit when one is set. When
the sum passes `DurableRetainedStateHeapShare` of the limit, the node logs a warning with the size of
each store, a reminder every ten minutes while the sum stays above the share, and one information line
when it is back under. The first check runs a few seconds after start, so a node that reloaded a large
state from its checkpoint warns before it serves load. The first check also logs the byte value of the
share, and a warning when `DurableRecordRetentionMaxBytes` is above that value.
`kahuna.durable_tx.retained_state_heap_share` reports the ratio on each tick. The warning changes no
retention.

**Settled identities.** A ledger slice remembers one settled identity (transaction, epoch and key) for
each key that a transaction settled on the partition, for 60 s of commit time measured from the slice's
watermark. A sweep of the expired identities starts once in each 15 s of commit time, so a slice holds
at most the identities of 75 s: key write rate × 75 s × 94 bytes.
`kahuna.durable_tx.settled_identity_entries` reports the count for each partition, and
`committed_head_ledger_bytes` includes their bytes. This memory has no size bound. The window is a
constant because the verdict it gives, the rejection of a replayed prepare of a settled leg, is a
replicated transition, and every replica must judge an entry by the same window. A size bound would
shorten the window under load, and a re-driven prepare that arrives after the window installs a pending
intent for a settled transaction.

A slice stores its identities in shards of at most 918 entries, so no array grows with their number. A
checkpoint capture and a whole-partition export read the shards in chunks of about 1,000 identities,
write each chunk to the file, and release the apply gate between chunks. The capture of a slice with one
million identities makes no allocation above 66 KB and holds the apply gate for less than 0.1 ms at a
time; `kahuna.durable_tx.ledger_capture_gate_hold` records the longest hold of each capture. The sweep
removes the expired identities of one shard at each settlement, and it waits while a capture runs. In a
prepared-intent snapshot and in a whole-partition section the settled identities come before the
intents. A reader parses the same message for either order.

**Large allocations of the retained state.** A node near its heap limit cannot always make one
allocation of megabytes, so the work that a loaded node repeats makes no single allocation above 1 MiB:

- The checkpoint capture of the records, the receipts and the prepared intents walks each store with no
  copy of its map.
- The retention sweep, which runs on each maintenance tick, walks the records and the intents in the
  same way.
- The load of a prepared-intent file at a restart, and the install of a whole-partition section, decode
  the snapshot one entry at a time. Each head and each settled identity goes into the slice before the
  next entry is read.
- The stores keep their entries in sharded maps: a fixed number of small concurrent maps, selected by
  a hash of the key. One concurrent dictionary replaces one bucket array for all of its entries at each
  doubling, on the apply path, and makes a new node for every entry at the same time. With shards, a
  resize is that of one shard. The prune of the heads removes each expired head as it walks the map.

| Map | Shards | Largest array, one dictionary | Largest array, sharded |
|---|---:|---:|---:|
| Completion receipts (1,120,000) | 256 | 11.2 MiB | 67 KB |
| Transaction records (560,000) | 128 | 5.4 MiB | 67 KB |
| Committed heads of a slice (500,000) | 32 | 5.4 MiB | 140 KB |
| Live prepared intents (170,000) | 64 | 2.6 MiB | 32 KB |

A sharded map has no atomic copy and no count across its shards. A range move and a backup need one
copy that is atomic across entries, so the stores take it under their apply gate, which every writer
of the map holds. Each store counts its own inserts and removes.

A lookup in a sharded map costs more than in one dictionary, because it selects a shard first: about
5 to 13 ns more for an intent lookup when the store holds intents, 12 ns for a receipt check and 2 ns
for a record lookup (`DurableStoreLookupBenchmark`). A store that holds no intent answers an intent
lookup from its live count, with no hash of the key: 0.4 ns, against 6 ns with one dictionary.

**The out-of-memory restart breaker.** A node whose heap limit cannot hold its restart baseline dies of
an out-of-memory fail-fast on every start, inside its restore or its first snapshot install, and under an
orchestrator it crash-loops while costing the leader a snapshot export per loop. The fail-fast policy
records each such exit in `out-of-memory-exits.log` under the storage path (when the process failed, how
long it had been up, the managed heap limit, the site). At start the node reads the ledger: a trailing
run of exits that happened within ten minutes of starting, within the last hour, under the heap limit
the process still runs with, of `OutOfMemoryRestartBreakerThreshold` or more
(`--oom-restart-breaker-threshold`, default 3, 0 disables) trips the breaker. The node still starts,
restores and votes, but withholds its candidacy for every partition it hosts and reports `ready: false`
on `/v1/cluster/health` with the reason in `storageFault`;
`kahuna.process.out_of_memory_restart_breaker_trips_total` counts the trip. Raising the memory limit
changes the heap limit the ledger lines are matched against and clears the count on its own; so does an
hour without a crash, or removing the file. The breaker does not defer the restore or refuse installs: a
refused install still costs the leader the export, and a restore without the durable-2PC metadata would
answer idempotency and fence questions wrongly.

---

## 10. Maintaining and extending the coordinator

The safest way to add a transaction-scoped operation is to treat registration, participant execution,
and completion as one protocol. Use this checklist:

1. Add an `OperationKind` without renumbering existing values, and keep its gRPC enum value in
   lockstep.
2. Build a structured digest that includes every input capable of changing behavior. Include null,
   empty, bounds, inclusivity, durability, timestamps, flags, and canonical batch order where
   applicable.
3. Require both the coordinator key and operation ID for an interactive request. Supplying only one
   is malformed; never silently fall back to an unregistered mutation path.
4. Register outside the participant actor before dispatching any side effect.
5. Define the exact confirmed `OperationEffect`. Do not record a modified key or lock for a failed or
   transient response.
6. Cache a participant result before sending completion, and drive completion without the caller's
   cancellation token once the participant has mutated.
7. Replay the original response and completion payload for the same operation ID. A conflicting
   declaration must be rejected.
8. Make cleanup idempotent and state which acknowledgements are mandatory before `RolledBack` may be
   published.
9. If the operation adds a persistent mutation shape, trace it through durable prepare, the canonical
   record decision, resolution/materialization, replication/restore, intent recovery, and range
   split/merge receipt movement.
10. Exercise local and remote coordinators, duplicate IDs, lost completion, operation-versus-finalize,
    commit-versus-rollback, restart, and partial participant failure.

### Invariants

- The server working set is authoritative; clients may inspect it but never supply it to finalize.
- Registration and the accepting/finalizing transition share one lock. There must be no check-then-act
  gap that lets an operation join after the fence.
- Only the owner of the current finalize attempt executes finalization; all other callers mirror it.
- A non-terminal `MustRetry` releases the attempt slot but never reopens data operations.
- The first confirmed persistent modified key is the immutable anchor. Batch folding order must be
  deterministic and string comparisons must remain ordinal.
- Once the canonical record's compare-and-set commits, rollback is no longer legal. Settling the
  prepared intents belongs to resolution and recovery.
- The canonical record moves `Undecided → Commit`/`Abort` exactly once; the commit timestamp, decision
  deadline, and participant manifest frozen at initialization never change afterward.
- The finalizer reports whatever the record became after apply, never what the attempt
  requested — a concurrent recovery abort can win the race in the log.
- Terminal retention is written before the active session is removed, closing the duplicate-finalize
  race.
- Reapers and recovery use HLC time and the same routing/finalize gates as request traffic.

### Review path

When reviewing a coordinator change, trace one successful operation and one failure through all of
these boundaries:

```text
SDK or server caller
  -> external transport
  -> coordinator-key routing
  -> BeginOperation
  -> participant routing and actor
  -> participant result cache
  -> CompleteOperation
  -> frozen working set
  -> prepare / commit or rollback
  -> canonical record decision + intent resolution
  -> recovery / reaper / split-merge receipt movement
```

Beyond a green happy-path test, cover acknowledgement loss, concurrent
finalizers, a remote coordinator, a leader change, and a crash after the canonical record commits but
before every prepared intent is materialized and settled.

---

## 11. Diagnostics and focused tests

The coordinator currently relies primarily on structured logs. Useful messages include:

- interactive transaction started, committed, or rolled back;
- unknown commit/rollback handles;
- unacknowledged operation completion retained for retry, acknowledged by the detached retry, or given
  up by it (with the reason);
- a finalize drain that still waits after 2 s, with the id, kind and age of each pending operation (at
  most one such log a second for each node), so a pending record can be matched with the participant's
  warning for the same operation ID;
- read dependency revision changes and write-skew aborts;
- participant commit/rollback retry exhaustion;
- canonical-record and prepared-intent replication errors;
- prepared-intent recovery sweep failures;
- completion-receipt snapshot load/save errors;
- split/merge receipt handoff not durable, aborting cutover;
- abandoned-session reaping and cleanup failures.

Durable-path health is also exposed as metrics: `late_commit_rejections` (a commit attempt that missed
its decision deadline), `deadline_expiry_aborts` (recovery presume-aborting an undecided record whose
deadline passed), `deadline_extensions{outcome}` (lease renewals by live finalizes),
`prepare_retry_loops{outcome}` (how each contended prepare loop ended, including `deadline_lapsed` for a
settlement-lag wait that answered `MustRetry` without an abort, and `clock_offset` for a commit timestamp that a
partition leader refused), and the `decision_deadline_margin_ms`
histogram (the adaptive margin being chosen). A rising rejection/expiry rate is the signal to widen the
deadline configuration; a rising `extended` rate shows the healthy commits the frozen deadline alone
would have presumed aborted.

Three counters cover completions that are not acknowledged. `kahuna.transactions.unacknowledged_completions`
has the tag `result`: `kept` (a detached retry started), `driven` (it got the completion acknowledged),
`recovered` (a same-ID retry of the caller completed it first), `given_up` (the retry stopped with no
acknowledgement), `not_started` (the node already ran its limit of retries) and `session_gone` (no node
holds the session, so the completion was dropped). A `given_up` or `not_started` count can leave a record
pending. `kahuna.transactions.unanswered_registrations` counts the registrations that a node sent and got
no answer for; each starts a detached release. `kahuna.transactions.slow_finalize_drains` (tag `phase`:
commit, rollback, close) counts the drains that waited past the 2 s report threshold.

The focused server tests are organized around the same boundaries:

| Area | Test file |
|---|---|
| Registry, digest, working-set copies | `TestTransactionOperationRegistry.cs` |
| Routing, deduplication, close/finalize fence, anchors | `TestTransactionRegistrationRouting.cs` |
| Locking, read validation, snapshot policy | `TestTransactionConcurrencyPolicy.cs` |
| Concurrent commit/rollback/finalize attempts | `TestFinalizeSlot.cs` |
| Public SDK session behavior | `TestClientTransactionRegisterRemote.cs` |
| Reaper/finalize-slot interaction | `TestSessionReaping.cs` |
| Reads sent whole to one leader | `TestWholeRegisteredReadCluster.cs` |
| Completions that are not acknowledged | `TestReadCompletionNotAcknowledged.cs`, `TestUnacknowledgedCompletionRetry.cs`, `TestUnacknowledgedCompletionRetryCluster.cs` |
| Completion receipt persistence and movement | `TestCompletionReceiptDurability.cs`, `TestCompletionReceiptTransfer.cs`, `TestReceiptReleaseReplication.cs` |
| Canonical record state machine and store | `TestTransactionRecordStateMachine.cs`, `TestPreparedIntentStore.cs` |
| Durable finalize protocol and recovery | `TestDurableTransactionFinalizer.cs`, `TestDurableTransactionRecovery.cs`, `TestDurableFinalizeInputBuilder.cs` |
| Decision-deadline estimator and consult | `TestFinalizeLatencyEstimator.cs`, `TestDurableOutcomeConsultation.cs` |
| Commit or rollback of a lost session | `TestDurableOutcomeConsultation.cs`, `TestLostSessionAbortRecord.cs`, `TestLostSessionPresumedAbort.cs` |
| Record anchor on write answers | `TestWriteAnswerRecordAnchor.cs`, `TestLostSessionPresumedAbort.cs` |
| Durable-intent read/scan/write visibility | `TestDurableIntentReadVisibility.cs`, `TestDurableIntentScanVisibility.cs`, `TestDurableIntentWriteVisibility.cs`, `TestPreparedIntentVisibility.cs`, `TestPreparedIntentScanMerge.cs` |
| Durable activation, persistence, replication, end-to-end | `TestDurableIntentActivation.cs`, `TestDurableIntentPersistence.cs`, `TestDurableIntentReplication.cs`, `TestDurableIntentTransactionEndToEnd.cs`, `TestDurableSchedulerCoalescing.cs` |
| Two-phase commit and failover recovery | `TestTwoPhaseCommitRecovery.cs`, `TestKeyValueFailoverCoherence.cs` |

Run focused filters first. For example:

```sh
dotnet test Kahuna.Server.Tests/Kahuna.Server.Tests.csproj -c Debug \
  --filter FullyQualifiedName~TestTransactionOperationRegistry \
  --logger "trx;LogFileName=transaction-coordinator.trx" \
  --logger "console;verbosity=normal"
```

Run only one `dotnet test` process at a time. The Docker-backed client project needs a live cluster;
the server project does not.

---

## 12. File map

| File | Responsibility |
|---|---|
| `Kahuna.Client/KahunaTransactionSession.cs` | Public session API, per-call operation IDs, local status, handle, and commit/rollback behavior. |
| `Kahuna.Client/KahunaTransactionOptions.cs` | Public policy options. |
| `Kahuna.Client/Communication/KahunaWriteResult.cs` | Answer of a single-key write on a client transport: success, revision, elapsed time and record anchor. |
| `Kahuna.Shared/KeyValue/TransactionHandle.cs` | Canonical transaction identity and durable record anchor. |
| `Kahuna.Shared/KeyValue/KeyValueWriteAnswer.cs` | Answer of a single-key write: outcome, revision, modification time and record anchor. |
| `Kahuna.Shared/KeyValue/TransactionOperationId.cs` | Stable 128-bit operation identity. |
| `Kahuna.Shared/KeyValue/TransactionReadPolicy.cs` | Read-validation and decision-durability enums. |
| `Kahuna.Core/KeyValues/Transactions/TransactionCoordinator.cs` | Session registry, finalize slot, read validation, 2PC, cleanup, terminal retention, and reaping. |
| `Kahuna.Core/KeyValues/Transactions/Data/TransactionContext.cs` | Lifecycle lock, operation registry, working-set folding, anchor assignment, drain signal, and snapshots. |
| `Kahuna.Core/KeyValues/Transactions/Data/OperationDigest.cs` | Stable structured request digests. |
| `Kahuna.Core/KeyValues/Transactions/Data/OperationCompletionPayload.cs` | Transport-neutral confirmed effects and cached response data. |
| `Kahuna.Core/KeyValues/Transactions/Data/RegisteredRead.cs` | A registered read that one node sends whole to another, and its answer. |
| `Kahuna.Core/KeyValues/Transactions/Data/ParticipantOperationCache.cs` | Node-local recovery for an applied operation whose coordinator completion was not acknowledged. |
| `Kahuna.Core/KeyValues/KeyValuesManager.cs` | Register-remote wrappers, completion folding, operation-result recovery, durable-record/intent replication seam, and the prepared-intent recovery sweep. |
| `Kahuna.Core/KeyValues/KeyValueLocator.cs` | Coordinator-key, participant-key, and anchor-key routing. |
| `Kahuna.Core/Communication/External/Grpc/KeyValuesService.cs` | External transaction and internal registration/finalize protocol endpoints. |
| `Kahuna.Shared/Communication/Grpc/Protos/keyvalues.proto` | Stable wire messages and enum values. |
| `Kahuna.Core/KeyValues/CompletionReceiptStore.cs` | Persistent-participant completion proof and receipt snapshots. |
| `Kahuna.Core/KeyValues/Transactions/TransactionRecordStore.cs`, `TransactionRecordStateMachine.cs` | Canonical `(TransactionId, Epoch)` record: compare-and-set decision, replication, snapshots, and retention removal. |
| `Kahuna.Core/KeyValues/Transactions/PreparedIntentStore.cs`, `PreparedIntentStateMachine.cs` | Per-key prepared intent: idempotent prepare/resolve/remove deltas and recovery due-set queries. |
| `Kahuna.Core/KeyValues/Transactions/DurableTransactionFinalizer.cs`, `DurableFinalizeInputBuilder.cs` | The durable-intent finalize protocol (initialize → prepare → validate → decide → resolve) and the frozen input it drives. |
| `Kahuna.Core/KeyValues/Transactions/TransactionCoordinator.LostSession.cs` | The answer of a commit or a rollback with no session: the record lookup, the abort from absence, and the abort of an undecided record past its deadline. |
| `Kahuna.Core/KeyValues/Transactions/DurableTransactionRecovery.cs`, `PreparedIntentMaterializer.cs` | Participant-side recovery sweep and intent-to-key/value materialization. |
| `Kahuna.Core/KeyValues/Transactions/FinalizeLatencyEstimator.cs`, `DurableTransactionMetrics.cs` | Rolling finalize-p99 estimate that sizes decision deadlines, and the durable-path counters/histogram. |
| `Kahuna.Core/KeyValues/Transactions/PreparedIntentVisibility.cs`, `PreparedIntentScanMerge.cs`, `Handlers/DurableReadVisibility.cs`, `Handlers/ForeignIntentWriteResolver.cs` | Reading and scanning committed-but-unmaterialized intents, and resolving a foreign intent on a conflicting write. |
| `Kahuna.Core/KeyValues/PreparedIntentRecoveryActor.cs`, `TransactionReaperActor.cs` | Periodic prepared-intent recovery and abandoned-session cleanup triggers. |
| `Kahuna.Core/KeyValues/Handlers/TryPrepareMutationsHandler.cs`, `TryCommitMutationsHandler.cs` | Ephemeral 2PC prepare/commit; persistent keys use durable-intent finalization and materialization/settlement apply. |
| `Kahuna.Core/KeyValues/KeyValueReplicator.cs`, `KeyValueRestorer.cs` | Receipt reconstruction on replication and WAL restore. |
| `Kahuna.Core/Persistence/BackgroundWriterActor.cs` | Receipt snapshot ordering before partition checkpoints advance WAL retention. |
| `Kahuna.Core/KeyValues/Ranges/RangeSplitter.cs`, `RangeMerger.cs` | Replicated, cutover-gating completion-receipt handoff across routing changes. |

---

## 13. Mental model

A transaction begins as an in-memory server session routed by a stable coordinator key. Every
interactive operation registers a unique declaration before touching participant state, then reports
only its confirmed effects back to the coordinator, which builds the authoritative working set and
deduplicates retries. The first commit, rollback, close, or reap closes registration and owns a single
finalize attempt while concurrent callers mirror its outcome; it drains earlier operations, freezes
the working set, and runs 2PC or cleanup from that snapshot. Best-effort outcomes remain replayable
only inside a bounded in-memory window. Durable mode finalizes an all-persistent transaction through
durable-intent 2PC: a canonical `(TransactionId, Epoch)` record decides the outcome by compare-and-set,
each modified key is staged as a replicated intent, and participant leaders materialize or presume-abort
those intents from the record — so the prepared writes and the decision survive coordinator loss even
though the active in-memory session does not. Durability begins at prepare.
