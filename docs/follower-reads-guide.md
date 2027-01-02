# Follower reads guide

A follower read is a read at a past timestamp that a replica answers from its own state, without leading the
partition and without a message to the leader. It removes one network round trip for a client that is close to a
follower, takes read load off the leader, and goes on working on a node that is cut off from the leader.

The setting is `FollowerReads` (CLI `--follower-reads`). It is off by default and needs the commit admission window,
`CommitAdmissionLagMs` (CLI `--commit-admission-lag-ms`).

## Which reads a replica serves

A replica serves a read when all of these hold:

- the data is persistent;
- the read names a read timestamp, and no transaction, lock owner or revision;
- the key space is routed by hash (see [Key spaces routed by key range](#key-spaces-routed-by-key-range));
- the node hosts the partition of the keys;
- the read timestamp is at or below the partition's *closed timestamp* on that node.

This covers get, exists, their batched forms, bucket scans, range scans, and batched point and range probes without
locks. A scan that reads at the timestamp of its first page (`ScanSnapshot`) goes to the leader, because it waits for
the commits in progress.

Any other read takes the path it takes with the setting off: the node forwards it to the leader. The client gets the
same answer in both cases, and no new response type. A replica tries once and never waits: when its own state cannot
answer at once, it forwards the read. One such case is a key that the node does not hold in memory and that has several
versions waiting for the next flush: a read is forwarded when its timestamp is not older than all of them. A lag well
above the flush interval (`DirtyObjectsWriterDelay`) keeps this rare for scans. The first single-key read of such a key
loads it into memory, and later reads find it there.

A batch over several partitions is split by partition. The node serves the partitions it can and forwards the rest.

## The closed timestamp

The closed timestamp of a partition on a replica is a promise with two parts: no commit at or below it arrives later on
the partition, and the value of every commit at or below it is on this node.

With the commit admission window on, an entry with time τ admits only commits above `τ − L`, where L is
`CommitAdmissionLagMs`, and the entry times of one partition never go down in log order (see
[Progress watermarks and the commit admission window](keyvalue-watch-streams-guide.md#progress-watermarks-and-the-commit-admission-window)).
After an entry with time τ applied, the closed timestamp is therefore 1 ms below the lowest of:

- `τ − L`;
- the lowest commit timestamp of a prepared intent of the partition that is not resolved yet;
- the lowest commit whose value this node still verifies, after a settlement that did not find the value locally.

On an idle partition the leader proposes an empty entry about every L/2 (between 100 ms and 1 s). A read is served by a
follower when its timestamp is older than about L, plus up to one second, plus the replication delay. With L at
5 seconds, a client that reads 7 seconds in the past is served by a follower in normal operation.

A transaction that prepared and does not resolve keeps the closed timestamp below its commit until it resolves.

## Asking for the newest local timestamp

`IKahuna.GetNewestLocalReadTimestamp(keySpaces)` answers the newest timestamp at which the node can read all the given
key spaces from its own state. A caller that accepts data up to some age asks first, compares the answer with the oldest
timestamp it accepts, and gives the chosen timestamp to its reads. The call sends no message and waits for nothing.

| State of the node | Answer |
|-------------------|--------|
| It leads every partition of the key spaces | The present |
| It hosts the partitions that it does not lead, and serves follower reads of them | The lowest closed timestamp of those partitions |
| It cannot serve one of the key spaces | `HLCTimestamp.Zero` |

The answer is advice, and a read at it returns the same rows as on the leader. When leadership moves or a replica stops
serving after the answer, the read is forwarded. Two answers can go down in time, for example after the node lost the
leadership of a partition, so a caller that needs reads that never go back keeps its own lowest timestamp.

## Turning it on

1. Set `CommitAdmissionLagMs` to the same value on every node, and restart them one by one. 5000 is a good start: a
   transaction whose commit needs longer than the lag to reach a participant's log is refused with a retryable answer.
2. When every node runs with it, set `FollowerReads` on the nodes that should serve such reads.

A node refuses to start with `FollowerReads` on and no `CommitAdmissionLagMs`.

A node without the window, or with a wider one, can commit at a timestamp that a replica already served. The bound
travels in every entry, so a replica sees this: it logs a warning and serves no follower reads of that partition for 60
seconds. A cluster that is half configured therefore forwards its reads until the last node has the setting.

## When a replica stops serving a partition

| Reason | Serves again |
|--------|--------------|
| The node replays its log after a start | At the first new entry after the replay |
| An entry failed to apply | After a snapshot install or a restart |
| A snapshot install replaces the partition's state | At the first new entry after the install |
| The node lost the partition and deletes its rows | After the node receives the partition again |
| A commit arrived with no lag bound, or with a wider one | 60 seconds after the last such commit |
| A commit arrived at or below the closed timestamp, or an entry time went down (logged as an error) | 60 seconds later |
| The node's state is known to be incomplete (see the [leadership fencing guide](leadership-fencing-and-apply-fingerprint-guide.md)) | After the repair |

A read that was in progress when the state changed is dropped and forwarded.

A replica refuses a timestamp whose history it no longer has, as a leader does (see the
[snapshot floor guide](mvcc-snapshot-floor-guide.md)). It then forwards the read, and the leader answers if it still has
the history.

## Limits

### Key spaces routed by key range

These are always read from the leader. The range map of a follower can be behind a split or a merge, and the closed
timestamp of the partition it names says nothing about writes on the partition that has the keys now.

### A replica that lost an entry without noticing

A replica that misses a committed entry and has not detected it can answer without the value. The apply fingerprint
comparison finds such a replica and stops it, but it runs when leadership changes, so a follower can serve in that state
until then. A failed apply is detected at once and does not fall under this limit.

### Expiry

Expiry is judged at the time of the read, on the node that serves it. A key that expired between the read timestamp and
now is absent from the answer, on a follower and on the leader alike.

## Observability

The dashboard metrics endpoint (`/v1/dashboard/metrics`) of each node serves these metrics. Its counters start at zero at
the first request to the endpoint after the process starts, and not when the process starts. Reads before that request
are not in the counts, so send one request to each node before you measure. A counter has no row before its first count.

| Metric | Kind | Meaning |
|--------|------|---------|
| `kahuna.kv.replica_read.served_total` | counter | Reads this node answered as a replica, by `kind`. A batch counts once per partition. |
| `kahuna.kv.replica_read.declined_total` | counter | Reads with the shape of a follower read that were left to the leader, by `reason`. |
| `kahuna.kv.replica_read.suspended_total` | counter | Times a partition stopped for 60 seconds, by `reason`: `unbounded_commit`, `commit_below_closed`, `entry_time_went_down`. |
| `kahuna.kv.replica_read.closed_lag_ms` | gauge | The largest gap on the node between its clock and the closed timestamp of a hosted partition. |
| `kahuna.kv.replica_read.unserved_partitions` | gauge | Hosted partitions that serve no follower reads now. |

The reasons of `declined_total`:

- `not_closed`: the timestamp is too recent. An application that gives its ordinary reads the current time as their
  timestamp counts each of them here, so the count alone shows no problem. Compare it with `closed_lag_ms`: a high lag
  means that a transaction does not resolve or that replication is behind, and a normal lag that the timestamps are too
  close to the present.
- `fenced`: the partition is stopped for a reason in the table above, or had no entry yet since the start.
- `not_hosted`, `key_range`, `sealed`, `gated`, `stopping`: the node cannot serve the partition or the key space.
- `unanswered`: the local state could not answer at once.
- `discarded`: the state changed under the read.

`commit_below_closed` and `entry_time_went_down` must stay at zero. Either one means that a follower read may have
missed a commit.

## Code map

| Type | Role |
|------|------|
| `ReplicaClosedTimestamps` | The closed timestamp, the fences and the holds of each partition |
| `ReplicaSnapshotReads` | Decides whether the node serves a read, reads locally, and checks the state again after the read |
| `ReplicaReadMetrics` | The counters |
| `LocatorRouting.ReplicaReads` | Where the read, scan and probe operations of the locator ask for a follower read |
| `LocatorReadOperations.GetNewestLocalReadTimestamp` | Answers the newest timestamp the node can read at by itself |
| `CommitAdmission` | The admission window |

An operation asks for a follower read after its leadership check failed and before it looks for the leader. The path of
a read on the leader is the same with the setting on and off.
