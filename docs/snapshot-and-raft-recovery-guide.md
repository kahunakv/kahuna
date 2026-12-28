# Snapshot installation and Raft recovery guide

Kahuna registers whole-partition state transfer with Kommander. A replica that needs history below the
available Raft log floor can be seeded from its leader's snapshot and replay the retained tail. This
supports catch-up and repair under both full replication and per-partition placement; it is separate
from operator-triggered [backups and PITR](backups-and-point-in-time-recovery-guide.md).

For replica moves and staging-cap sizing, see the
[replication factor guide](replication-factor-guide.md#6-how-a-replica-move-proceeds). For detection and
containment of a divergent replica, see the
[leadership fencing guide](leadership-fencing-and-apply-fingerprint-guide.md#containment). For a replica
whose store was damaged or lost — the store fail-stops, the node steps down, and an empty store under a
compacted log is rebuilt by exactly this snapshot install — see the
[storage engines guide](storage-engines-guide.md#7-storage-damage-and-the-store-identity).

## What a data-partition snapshot carries

`PartitionStateTransfer` exports key/value rows, persistent lock state, completion receipts,
transaction records, prepared intents, the committed-head/settled-transaction ledger and the
[range seals](key-range-sharding-guide.md#6-the-split-lifecycle) of the partition. The key/value rows are each key's current row, its revision at each registered snapshot hold,
and every revision from five seconds before the export onward. Other history is not carried, and a read
at a timestamp the snapshot did not carry is refused on the installed replica (see
[reads on an installed replica](mvcc-snapshot-floor-guide.md#reads-on-a-replica-seeded-by-a-snapshot-install)).
With `k` holds a key that moved past them costs up to `k + 1` rows, so a held partition's snapshot is
larger, and it is held in memory on the sender. The walk that finds them grows with the revisions written
since the oldest hold, so size memory and the live-replica retention window with long-lived holds in mind. Ownership is derived from the range map or hash routing over the node-global backend.
Export first drains queued backend writes so the rows include state applied through the requested
boundary. That drain is the writer's state-transfer flush (`BackgroundWriteType.FlushForStateTransfer`):
a full drain and the durability floors, without the targeted revision cleanup an ordinary explicit
flush runs afterwards, because the cleanup begins with a meta-partition catch-up confirmation that a
replica outside the committed roster cannot obtain (an install's drain parked on it for 174 s). This is an **at-least boundary**, not an exact point-in-time image: pages and store slices
can include later applies, and the receiver replays the retained tail idempotently. It is unsuitable
as an operator backup cut. It writes paged,
checksummed rows and store payloads into pooled segments rather than a growing contiguous array, and
moves to a file past a memory budget (see [Receive staging and deadlines](#receive-staging-and-deadlines)).
The complete exported snapshot still exists on the sender before the first chunk leaves: this is not a
streaming export.

An export first confirms the range map against the meta log, within 5 s, and refuses while a range move
into the partition has not cut over. A split or a merge writes the rows of its range into the
destination's log before its cutover, while the map still gives the range to the source. An export in that
window would leave those rows out, and its boundary would cover the log entries that wrote them. Two
states refuse:

- The partition owns no range and is not a hash partition: the new partition of a split before its
  cutover, or a partition that a merge retired.
- A merge stamp starts at the end key of a range that the partition owns, and the stamp's deadline
  passed less than one quiesce TTL (`--range-move-quiesce-ttl`) ago: the survivor of a merge before its
  cutover.

The leader retries a refused export with its failure backoff (at most 30 s). The exporting node logs
`The whole-partition export of partition #N at index I waits: ...` at Information. A map that cannot be
confirmed refuses the export in the same way.

Partition 0 uses `MetaSystemStateTransfer` instead: it transfers the range map and snapshot-floor hold
registry together. The data-partition streaming-install description below does not apply to that
separate metadata decoder.

## Verification, installation and failure

The receiver stages the complete transfer before installing it. Data-partition import makes two passes
through the seekable staged stream:

1. **Verify before changing state.** Check the partition id, every page/store checksum, and decoding of
   receipts, records and intents. Truncation, checksum failure or undecodable store entries leave the
   prior state untouched. When `OnePhaseApplyTimeValidation` is enabled, a snapshot lacking the
   committed-head ledger is refused.
2. **Replace the owned state.** Mark the install incomplete; drain queued persistence (the same
   state-transfer flush as the export); purge the
   partition's old backend rows and receipt/record slices; stream in the new rows, records and receipts;
   replace the intent/ledger slice (the node's old slice is released before the installed ledger is built,
   so the two are never resident together). Persist the durable-store snapshots, invalidate resident
   key/value and lock state, record the install for watch resume, then — as the last durable step, after
   every hook that could still fail — persist the partition's application-durability floor at the
   installed boundary (never below a floor the backend already holds), clear the incomplete marker, and
   tell the installed-through observers the boundary, which seeds the live durability tracker and the
   provider's cached floor. The floor step is what keeps WAL compaction from staying clamped at the
   pre-install floor right after an install, and what keeps a restart before the first post-install flush
   from reading a persisted floor below the compaction floor, the verdict that asks the leader for the
   snapshot that was just installed. It comes last because a floor at the boundary vouches for a complete
   install: persisted earlier, a crash in a later step would leave a retry's purge running under it, and a
   restart would trust the floor over rows the purge removed.

**Install duration is the fault to watch.** The whole import runs on the partition's Raft executor and
holds it: the follower applies nothing, acknowledges nothing and answers no heartbeat while it installs,
and the leader's live-replica log retention is a bounded window of recent entries. An install that
outlasts that window ends in a non-contiguous backfill and another install. Every install records its
phase durations on `kahuna.partition_install.phase_duration` (tag `phase`: `verify`, `gate`, `drain`,
`purge_rows`, `purge_stores`, `rows`, `stores`, `snapshots`, `floor`, `hooks`, `total`) and logs them at
Information; one that takes 10 s or longer is also logged at **Warning** with the breakdown, and counted on
`kahuna.partition_install.slow_total`. Both lines report the purge as owned pages deleted out of backend
pages scanned and the rows those pages held, so a purge that deleted nothing can be read as a family with
nothing of the partition's in it rather than an ownership filter that matched nothing. Read the
dominant phase: `drain` is the writer's queue and the storage engine (a drain of minutes with an idle
writer was the catch-up confirmation described above, fixed by the state-transfer flush), `purge_rows` is
the storage engine (the purge is a whole-family scan whose cost is the node's data, not the partition's,
plus one range delete per page), `stores` is the durable-2PC
metadata decode (hundreds of thousands of records, receipts and intents decode in a few seconds on an
idle node), `hooks` are the actors. At the shape of a busy durable-2PC partition (2,000 rows, 400,000
records, 800,000 receipts, 170,000 pending and 200,000 settled intents, a 159 MB snapshot) the whole
import measures about 2.5 s against the in-memory backend; a multi-minute install on the same shape is
the engine or the node's environment, not the decode.

Backend batches flush at 4,096 rows or after accumulated value bytes reach 16 MiB. The byte threshold
can be exceeded by the final row; it is not a maximum value size. Records and receipts are decoded one
entry at a time. The intent/ledger section is still decoded as a whole for replacement, and the final
installed state must fit the node. Streaming reduces temporary working memory; it does not make total
memory independent of partition size. A non-seekable input is copied once into pooled memory segments.
Kommander's staged receive streams are seekable, including disk-backed streams.

This is **recoverable replacement, not a backend transaction over the entire partition**. A storage or
invalidation-hook failure after mutation starts can leave partial rows. The incomplete marker remains;
a retry purges that attempt's owned state before installing again. The marker records interruption on disk,
but there is currently no production caller of `IsInstallIncomplete`; the marker alone does not
establish a startup serving fence. Automatic crash recovery from that marker must not be assumed. A second import of the same
partition while one runs is refused, rather than queued. The in-process install flag is released on success or failure;
other partitions have independent install gates. Install and un-host purge of one partition cannot
interleave. Cancellation or loss of a sender acknowledgement does not roll back an install already
running through Kommander's installer.

Transaction-record and receipt snapshot files are also decoded entry by entry at startup. Prepared
intent snapshots are parsed directly from a file stream but still retain the decoded intent state.

## Receive staging and deadlines

The server exposes these flags; embedded options with the `Raft` prefix are nullable and leave the
underlying default unchanged unless set:

| Server flag | Embedded option | Default | Meaning |
|---|---|---|---|
| `--raft-snapshot-max-pending-bytes` | `RaftSnapshotMaxPendingBytes` | 512 MiB; 64 GiB on an embedded node that stages on disk | Total staged bytes across receive sessions, on disk and in memory together. |
| `--raft-snapshot-max-pending-sessions` | `RaftSnapshotMaxPendingSessions` | 8 | Concurrent receive sessions. |
| `--raft-snapshot-staging-directory` | `RaftSnapshotStagingDirectory` | See below | Private directory for spilling received bytes. |
| `--raft-snapshot-staging-memory-bytes` | `RaftSnapshotStagingMemoryBytes` | 64 MiB | Resident staged-byte budget with a staging directory; zero stages entirely on disk. Ignored without a directory. |
| `--raft-snapshot-chunk-ack-timeout` | `RaftSnapshotChunkAckTimeout` | 15 s | Wait for a chunk acknowledgement, including the final chunk's install. |
| `--raft-snapshot-transfer-step-timeout` | `RaftSnapshotTransferStepTimeout` | 120 s; 15 min on an embedded node that stages on disk | No-progress bound for an export, stream read or chunk send, not a total transfer deadline. The whole export is one step, however steadily it advances. An export of 30 s or more logs a Warning with its time and size. |
| `--raft-reseed-request-timeout` | No corresponding option | 180 s | Bounds a requested repair's apply hold and the leader's pending checkpoint request. |
| `--raft-lost-acknowledged-entries-policy` | `RaftLostAcknowledgedEntriesPolicy` | `Quarantine` | What a partition does when its restore finds the log shorter than what the node had acknowledged: `Quarantine` (neither votes nor campaigns until repaired by the leader or a snapshot) or `AcceptAndLog` (accept the loss, log it at Critical, run normally). |

Server durations in this table are **milliseconds** on the command line. Embedded durations are
`TimeSpan`. Pending-byte/session caps must be positive and staging-memory bytes must be nonnegative.

The server default is no staging directory, so all staged bytes remain in memory. Embedded nodes with
`Storage = "sqlite"` or `"rocksdb"` and a `StoragePath` default to
`{StoragePath}/snapshot-staging_{StorageRevision}`; other embedded nodes default to memory staging.
An explicit embedded staging directory overrides this choice. `EmbeddedKahunaCluster.CreateInMemoryAsync`
gives each member a subdirectory named for that member under an explicit base staging directory. Without a fixed `StorageRevision`, the automatic staging
directory gets a fresh GUID on each construction; use a stable revision when reopening stored state.

Directories must be private to one node: Kommander deletes spill files there at startup. Distinct
storage revisions provide distinct automatic directories when hosts share a storage path. Spill-to-disk
limits staged-byte residency, not the decoded stores, backend caches or total heap.
A spill-file write failure fails that receive session and causes sender retries. Size the pending cap above the largest expected partition snapshot even when staging on disk.

An embedded node that stages on disk defaults the pending cap to 64 GiB, room for one retry of a 32 GiB snapshot while an install of it runs, because the cap there bounds disk rather than memory. The staging volume needs that room as well as the room for the installed rows. Every other node keeps Kommander's 512 MiB, where the cap is also the memory bound.

A receiver over its cap refuses the chunk without a reason, and the leader retries without end. An exporting node therefore compares each export with its own cap and logs a Warning naming both sizes when the export is larger. The cap should be the same on every node for that comparison to speak for the receiver.

An export keeps up to 64 MiB per buffer in memory, then moves to a file in `{StoragePath}/snapshot-export_{StorageRevision}`. Files there are deleted when the export is released, and any left by a crash are deleted at startup. A write failure there fails the export, and the leader retries. A node with no storage path, or one where that directory cannot be created, keeps exports in memory and logs a Warning in the second case.

The final chunk is acknowledged after installation finishes. An install longer than the acknowledgement
budget can cause a new export/transfer while the earlier import still runs. The effective chunk deadline
is the smaller of chunk-ack and transfer-step timeouts. Embedded validation rejects an explicitly set
chunk-ack timeout above the effective step timeout. Raise both on all nodes when installs may exceed
120 seconds; a larger staging cap alone does not fix slow-install retries.

For example, configure a persistent embedded host's receive path (other options omitted):

```csharp
var options = new EmbeddedKahunaOptions
{
    Storage = "rocksdb",
    StoragePath = "/var/lib/kahuna/node-a",
    StorageRevision = "node-a",
    RaftSnapshotMaxPendingBytes = 1024L * 1024 * 1024,
    RaftSnapshotStagingMemoryBytes = 32L * 1024 * 1024,
    RaftSnapshotChunkAckTimeout = TimeSpan.FromMinutes(3),
    RaftSnapshotTransferStepTimeout = TimeSpan.FromMinutes(4)
};
```

The equivalent server staging/deadline settings require an explicit directory:

```bash
kahuna-server \
  --raft-snapshot-staging-directory /var/lib/kahuna/node-a/snapshot-staging \
  --raft-snapshot-max-pending-bytes 1073741824 \
  --raft-snapshot-staging-memory-bytes 33554432 \
  --raft-snapshot-chunk-ack-timeout 180000 \
  --raft-snapshot-transfer-step-timeout 240000
```

## Replication scheduling and log retention

The following settings describe Kahuna's pinned **Kommander 1.9.3** behavior; a newer sibling checkout
can contain recovery changes that this build does not consume. These **server** options are passed to `RaftConfiguration`. They do not have matching
properties on `EmbeddedKahunaOptions` today; do not assume server/embedded configuration parity.

| Flag | Default | Semantics |
|---|---|---|
| `--raft-fan-out-before-local-write` | `true` | Queue the leader's proposed write and send to followers concurrently. Quorum completion still requires the leader's local write to be durable. If that write fails after fan-out, followers may hold the proposal: the outcome can be unknown, rather than proof of rejection. |
| `--raft-follower-apply-in-own-turn` | `true` | Acknowledge follower appends before delivering committed entries to the application in separate executor turns. Apply remains ordered; a replication acknowledgement is not proof that the follower's application has caught up. The system partition still applies inline. |
| `--raft-follower-apply-turn-time` | 100 µs | Cooperative time budget per follower apply turn; at least one entry is delivered. `0` leaves only the entry budget. A long callback can exceed the time budget. |
| `--raft-follower-apply-turn-budget` | 1024 | Entry budget per follower turn; nonpositive disables the count bound. A large backlog can increase the effective budget. |
| `--raft-compaction-live-replica-lag-window` | 180000 ms | Time-sized recent history that raises the live-replica retention depth. `0` uses the entry budget alone. |
| `--raft-compaction-live-replica-lag-cap` | 10000000 entries | Caps the window's increase; nonpositive disables that increase. Does not lower a larger entry budget. |

The effective retention depth is
`max(CompactionLiveReplicaLagBudget, min(recent-window entries, CompactionLiveReplicaLagCap))` when the
window is enabled. `--raft-compaction-live-replica-lag-budget` defaults to 1,000,000 entries. Retention
uses the leader's observed commit rate; a new leader initially uses the entry budget. It is a bounded
catch-up aid, **not a guarantee that a pause of that many milliseconds always avoids a snapshot**.
Liveness, the separate silent-peer retention window, checkpoints, application durability and PITR floors
also constrain compaction. A replica outside retained history still needs snapshot seeding.

`--raft-grpc-max-message-bytes` defaults to 16 MiB and bounds peer send/receive messages. Keep outbound
batch/backfill payload limits below it to allow protocol overhead. Raise receivers' message limits
before raising senders' payload sizes. These transport limits do not replace snapshot staging caps.

`--raft-transport-send-timeout` defaults to 15000 ms and needs Kommander 1.16.14 or later. It bounds each
send step to a peer: the wait for the stream, the stream write and the handshake. A write that reaches the
limit is abandoned, its channel is rebuilt, and Raft sends the lost message again. A whole send is abandoned
after three times the limit. Keep the value above 10000 ms, the connect budget of a peer channel: a lower
value rebuilds the channel to a peer that is slow to accept a connection. `0` disables these limits.
