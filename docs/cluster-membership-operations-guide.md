# Kahuna cluster membership operations guide

This guide explains how a Kahuna cluster's set of nodes changes over time — adding a node, removing
one, replacing a failed one — and how the cluster keeps itself consistent while that happens. It is
written for two audiences:

- **Operators** running a multi-node Kahuna cluster who need to add capacity, decommission a node,
  recover from a failure, and see who is in the cluster right now.
- **Developers** maintaining the code who need the mental model and the invariants that must hold.

This guide covers *which nodes are in the cluster*. For *which nodes hold each partition's data* —
running with a replication factor instead of every node hosting everything — see the
[replication factor operations guide](replication-factor-guide.md).

> **Scope.** This guide is about **multi-node clusters**. The embedded/standalone single-node mode is
> deliberately unaffected by everything here — none of the flags below apply to it.

---

## 1. Overview

A Kahuna cluster is a set of nodes that agree, by consensus, on both your data *and* on **who the
members are**. The membership roster is a **committed record inside the cluster**, changed one node
at a time through the same consensus mechanism that protects your data. There is no peer list to edit
by hand.

This has three consequences:

- Adding a node is a *committed change* to the roster, not a restart of every peer.
- Removing a node is a *committed change* too — whether the node leaves politely or is detected dead.
- Because membership is consensus-backed, the cluster never loses track of who can vote, and it
  refuses any change that would break its own ability to make decisions.

> **Decision — membership is a committed record.** The alternative —
> every node carries a static list of its peers — means adding a node requires editing and restarting
> all of them, and any disagreement between those lists is a split-brain risk. Making the roster a
> consensus record means there is exactly one authoritative answer to "who is in the cluster," it
> changes atomically, and a joining or leaving node can never inflate or corrupt the vote count.

---

## 2. Membership concepts

A few terms you need for the rest of the guide.

**Roles.** Every node in the roster has one of these roles:

| Role | Meaning |
|---|---|
| **Voter** | A full member. Counts toward quorum; can be elected leader. |
| **Learner** | A node that has joined but is still catching up. Receives data but does **not** vote yet. |
| **Leaving** | A node that has begun a graceful exit. On its way out; no longer counted as a full member. |
| **NotMember** | Not part of the cluster. |

**Quorum** is a strict majority of **Voters** — and *only* Voters. Learners, leaving nodes, and any
gossip/discovery chatter never enter the math. A 3-Voter cluster needs 2 to make progress; a 5-Voter
cluster needs 3.

**The system partition (P0).** Beyond your data partitions, the cluster keeps a special internal
partition that holds the membership roster. Its leader is the node that commits roster changes. When
this guide says "the cluster commits a membership change," it means a write to this partition.

**How a node becomes a full member — the Learner→Voter path:**

```
   new node                     existing cluster
   ────────                     ────────────────
      │   join (seed-based)            │
      ├──────────────────────────────►│   commit: add as Learner
      │                               │   (does NOT change quorum)
      │   ◄── backfill: log entries ──┤   Learner catches up
      │                               │
      │   caught up + stable a while  │   commit: promote to Voter
      │   ◄────────────────────────── │   (now counts toward quorum)
      ▼                               ▼
   serving as a Voter
```

A node always enters as a **Learner** first, catches up by receiving log entries (called *backfill*),
and is **automatically promoted** to Voter once it is close enough to current and has stayed stable
for a short window. The existing Voters keep quorum the entire time — the new node doesn't count until
it's ready.

> **Concept — joining as a non-voting Learner.** If a brand-new, empty node counted as a Voter
> immediately, it would change the quorum math before it had any data — and could even be needed to
> form a majority while still catching up, stalling the cluster. Entering as a Learner means a join is
> always safe: the cluster's ability to make decisions is never weakened by a node that isn't ready.

---

## 3. Two ways a node enters the cluster

There are two distinct entry paths, and choosing the right one matters.

### Greenfield boot — forming a fresh cluster
When you start a brand-new N-node cluster, each node is given the initial peer list
(`--initial-cluster`) and they discover each other and seed an all-Voters roster on first leadership.
This is the default; you do nothing special. Use it **only** when standing up a cluster from scratch.

### Runtime join — adding a node to a cluster that is already running
To add a node to a **live** cluster, start it with **`--join-existing`** and point `--initial-cluster`
at some existing members (used as *seeds* to contact). The node calls in, is admitted as a Learner,
catches up, and is promoted — while the existing Voters keep serving throughout.

```
  kahuna-server --join-existing \
                --initial-cluster "node-a:8001,node-b:8001,node-c:8001" \
                ...other flags...
```

> **Decision — the join mode is an explicit flag.** A node could in principle try to
> infer "am I forming a new cluster or joining an existing one?" from what it sees — but guessing wrong
> is catastrophic: a node that thinks it's greenfield can seed a *second*, competing roster. Making it
> an explicit choice (`--join-existing` or not) means a fresh node can never accidentally fork the
> cluster. The seed list reuses `--initial-cluster` so there is only one place to configure endpoints.

---

## 4. Adding a node — step by step

1. **Provision the node** with its identity (node id/endpoint) and the same cluster configuration
   (partition count, storage, etc.) as the rest of the cluster.
2. **Start it with `--join-existing`** and `--initial-cluster` listing one or more reachable current
   members as seeds.
3. The node blocks during startup until it has been **promoted to Voter** — it does not begin serving
   as a full member until it's caught up. (If it cannot be promoted, startup fails loudly rather than
   running half-joined — see §8.)
4. **Verify** with the roster read (§7): the new endpoint should appear as `Voter`, and the membership
   version should have advanced.

You do **not** restart or reconfigure the existing nodes.

If `raft.clock.limit_suspended` is `1` on the existing nodes, the clock of the cluster is ahead of real time.
A node with an empty store then refuses their messages and does not join. Start it with
`--raft-max-clock-offset 0`, and see [Clock offset limit](#clock-offset-limit).

---

## 5. Removing a node

### Decommissioning a running node (the API)
Ask the node to leave, then stop it:

```
POST /v1/cluster/leave        # on the node you are removing
```

or `kahuna-cli --cluster-leave --node https://node-3:8082` (in the interactive console:
`cluster leave <endpoint>`), or the `Cluster.Leave` gRPC call, or `KahunaClient.LeaveCluster(nodeUrl)`.

The call returns once the removal is **committed**, so a scale-down can sequence node removals without
polling the roster. The node keeps serving its port afterwards — it has to, in order to answer you —
and reports itself **not ready** on `/v1/cluster/health` from that moment, so load balancers stop
routing to it. Stopping the process is your next step, and only when the answer says it left.

| Outcome | HTTP | What it means |
|---|---|---|
| `Committed` | 200 | It is out of the roster. Stop the process. |
| `NotAMember` | 200 | It was already out (you retried, or it had been evicted). Nothing to do. |
| `RefusedInsufficientVoters` | 409 | Removing it would leave zero Voters. **Never retry** — see the safety floor below. |
| `RefusedDrainInProgress` | 503 | Another node is already draining, and only one decommission runs at a time. Nothing changed; retry once that one finishes. |
| `NotInitialized` / `NoLeader` | 503 | It could not attempt the removal. Retry later. |
| `Timeout` | 504 | Genuinely unresolved: the removal may still commit. **Re-read the roster** (§7) before deciding — do not assume either result. |
| `DrainTimedOut` | 504 | Its replicas were not fully evacuated in time, so it stays in the roster and keeps serving. Replicas already moved stay moved — retry to resume, or raise the drain timeout. |
| `Evicted` | 503 | The cluster evicted the node as a dead member while the request was in flight. It is out of the roster, but nothing was evacuated and it re-admits itself. **Do not stop the process**; retry once it is a member again. |

The response carries a `retryable` flag saying the same thing, so a script can branch on one field.
409 is the only status that is never worth retrying. The CLI exits non-zero whenever the node is
still in the roster.

### Draining a placed node before it leaves

On a cluster running a [replication factor](replication-factor-guide.md), a departing node normally
holds replicas that no survivor has a copy of. Removing it from the roster while the committed map
still names it would leave those ranges a replica short, silently — the map would look healthy while
the data was gone.

So a leave on such a node **drains first**: it takes a transitional roster role, the placement
controller evacuates its ranges onto survivors, and only then does the removal commit. The response's
**`drained`** field reports whether that happened:

- `drained: true` — every replica it held was copied to a survivor before it left. Redundancy was
  preserved end to end.
- `drained: false` on a `Committed` leave — nothing needed evacuating. That is the normal answer under
  full replication (every survivor already holds the data) and for a node holding no replicas.

Decide *whether to stop the process* from `left`; read `drained` to know whether per-partition
durability was preserved by evacuation rather than left to post-hoc repair.

A drain takes as long as the evacuation does — minutes for real data sets, since each range costs
roughly three placement passes. `--raft-decommission-drain-timeout` (default 2 minutes) bounds the
wait; on expiry the node is restored to a Voter and you get `DrainTimedOut`. Retrying resumes the
drain, since replicas already evacuated stay evacuated.

> **Decision — one drain at a time.** Two concurrent drains would take two Voters out of the
> denominator before either evacuation finished. A second leave is refused with
> `RefusedDrainInProgress` while one is in flight, so a scale-down script must remove nodes in
> sequence, not in parallel.

> **Decision — leaving and stopping are separate steps.** Coupling them (leave, then immediately exit)
> would put you back where the failure-detector path already is: you would never learn whether the
> removal committed before the process disappeared. Keeping them apart lets the caller confirm
> the committed roster *first*, and stop the node knowing the cluster has already let go of it.

### Graceful leave on shutdown (the flag)
A node can also commit its own removal on shutdown, without anyone asking it to, so the roster shrinks
immediately instead of waiting for failure detection. This is **off by default** and enabled with
**`--graceful-leave-on-shutdown`**. Use it when you are **retiring** a node for good and have no
orchestrator to drive the API call above.

> **Decision — graceful leave is OFF by default.** A **rolling restart** — bouncing each node to
> deploy a new version — is also a shutdown, and leaving on shutdown would make each restart evict the
> node from the cluster and then re-admit it. So leave is opt-in and means one thing: *this node is going away
> for good.* A plain restart (the common case) leaves the roster untouched.

### The safety floor: the cluster won't let you remove the last Voter
A leave that would drop the cluster to **zero Voters** is **refused**. Going from 2 Voters to 1 is
allowed; going from 1 to 0 is not. Over the API the refusal comes back as `RefusedInsufficientVoters`
(409) and the node carries on serving, unchanged — it keeps its role and its partition leaderships.
On the shutdown-flag path the node stops without committing a removal.

> **Concept — refusing the last-Voter leave.** Committing "remove the last Voter" would leave the
> cluster with no one able to make decisions — permanently bricked, with no quorum even to *undo* the
> removal. The cluster treats this as a terminal refusal: never retry it. Add a Voter first, or stop
> the cluster outright instead of shrinking it. Your data and roster are left intact either way.

A standalone (single-node) server and an embedded node refuse the leave in the same way. Such a node
forms its quorum from two in-process witnesses that hold no data. The roster lists the witnesses as
Voters, but they do not count as Voters for this check, because the node is the only one that holds
data. The answer is `RefusedInsufficientVoters` (409), and the node keeps its role and continues to
serve.

Versions up to and including 1.21.1 accept this request on a standalone or embedded node. They answer
`Committed` and commit the removal of the node from its own roster. Such a node cannot be recovered:

- It reports `NotMember`, and no write commits.
- A restart on the same data directory restores the same roster.
- The node does not join again, because it left by request.
- No command rewrites a committed roster.

The data stays on disk in the data directory. Do not send a leave request to a standalone or embedded
node of those versions.

### Automatic eviction of a dead node (SWIM)
If a node crashes or becomes unreachable **without** leaving, the cluster detects it through a gossip +
failure-detector layer (SWIM) and evicts it through the committed roster path. Detection is governed by
a few timeouts (§9): the cluster pings members, marks an unresponsive one *suspect*, waits out a
suspicion window, then waits a final grace period before committing the removal.

> **Concept — suspicion and grace exist to absorb hiccups.** A node that's briefly slow (a GC pause, a
> network blip) is not dead. The suspicion window and eviction grace give it time to respond before the
> cluster commits an irreversible "dead" verdict. Set these too tight and you'll evict healthy nodes on
> transient stalls; too loose and you'll carry a dead node longer. §9 covers tuning.

---

## 6. Replacing a node

Replacing a failed node is the two operations above, in order:

1. The old node is gone (crashed). Either let SWIM evict it (§5), or, if you took it down on purpose,
   it may already have left.
2. **Add the replacement** as a fresh runtime join (§4).

There is one caveat that can bite a long-running cluster: if the failed node was down for a *long*
time, or you're seeding a fresh node into a cluster that has been running for a while, the join can
fail because the cluster has already discarded the old log the new node would need to catch up from.
That's the compaction floor — §8.

---

## 7. Seeing who is in the cluster

The roster is readable three ways; all return the same thing — the membership version, every member
(endpoint, node id, role, the version at which it joined), and **this** node's role.

- **CLI (the operator's tool):**
  ```
  kahuna-cli --cluster-members
  kahuna-cli --cluster-members --format json     # machine-readable
  ```
  In the interactive console, type `cluster members`.
- **REST:** `GET /v1/cluster/membership`
- **gRPC:** the `Cluster.GetMembership` call

The human-readable CLI output prints a version/local-role header and a table with the role
colour-coded (Voter green, Learner yellow, Leaving red). The `--format json` form emits compact JSON
suitable for piping into other tools.

Use this to confirm a join completed, watch a leave take effect, or check the roster after a suspected
failure.

---

## 8. Catch-up below the compaction floor

A joining Learner normally catches up by replaying retained log entries. When the required entries
have already been compacted, Kahuna supplies whole-partition state transfer: the leader seeds the
replica from a snapshot, then backfills the retained tail. Data partitions carry key/value, persistent
lock and transaction state; the meta partition carries the range map and snapshot-floor holds.
Snapshot seeding is available today, including for replicas catching up after restart.

Compaction remains bounded by checkpoints and the application-durability floor. The background writer
checkpoints dirty partitions on `--checkpoint-interval` (default 30 s), including under sustained write
load; it does not require an idle interval. Raft's live-replica and silent-peer retention policies can
keep additional history available for backfill.

A snapshot is not guaranteed to fit or finish: insufficient receive-byte capacity, storage failures,
unsupported snapshot state or an install slower than the acknowledgement deadline can prevent catch-up.
If no suitable state-transfer provider is registered, a below-floor join still fails rather than
promoting an incomplete learner. The
[snapshot and Raft recovery guide](snapshot-and-raft-recovery-guide.md) describes installation,
staging, deadlines and retention settings.

A recent backup is another way to seed data, subject to the
[backup coverage and restore rules](backups-and-point-in-time-recovery-guide.md). Restoring an image
does not admit a node to membership: the join remains a separate committed operation. A backup is
no longer a mandatory workaround for all below-floor catch-up.

---

## 9. Tuning the failure detector and catch-up

These knobs are all optional — the defaults are sensible. Tune them only with a reason. Failure
detection requires the periodic ping to be enabled (it is, for cluster mode, by default).

| Flag | Controls | Default |
|---|---|---|
| `--raft-backfill-enabled` | Whether the leader ships catch-up batches at all (off leaves lagging followers permanently stale) | `true` |
| `--raft-backfill-threshold` | How far behind a follower can be before catch-up kicks in | `10` |
| `--raft-max-backfill-entries-per-round` | Max log entries shipped per catch-up round | `128` |
| `--raft-backfill-no-progress-min-age` | Milliseconds a follower must answer catch-up batches without progress before the leader offers it a snapshot (`0` disables the minimum) | `3000` |
| `--raft-backfill-seeded-catch-up-grace-cap` | Max milliseconds the leader defers escalating a follower that a snapshot install just seeded (`0` disables the grace) | `180000` |
| `--raft-learner-promotion-lag` | How close a Learner must get before it's eligible for promotion | `10` |
| `--raft-learner-promotion-stable-window` | Milliseconds it must stay caught up before promotion | `3000` |
| `--raft-learner-promotion-stall-warning-after` | Milliseconds a Learner may stay not promotable before one warning is logged | `30000` |
| `--raft-gossip-interval` | Milliseconds between roster/health gossip rounds | `5000` |
| `--raft-gossip-fanout` | How many peers each gossip round contacts | `2` |
| `--raft-ping-timeout` | Milliseconds to wait for a direct ping reply | `500` |
| `--raft-indirect-ping-fanout` | How many peers are asked to ping a suspect indirectly | `2` |
| `--raft-suspicion-timeout` | Milliseconds a member stays *suspect* before being declared dead | `5000` |
| `--raft-dead-member-eviction-grace` | Milliseconds a member stays dead before its removal is committed | `600000` |
| `--raft-max-clock-offset` | Farthest, in milliseconds, that a received timestamp may lead the wall clock of the node (`0` turns the limit off) | `15000` |
| `--raft-clock-offset-warn-threshold` | Difference in milliseconds between the wall clocks of two nodes above which a warning is logged (`0` turns the log lines off) | `500` |

> **Guidance — set the suspicion and eviction-grace timeouts generously.** A "dead" verdict is
> irreversible. On a network with occasional latency spikes or nodes that pause under load, give
> `--raft-suspicion-timeout` and `--raft-dead-member-eviction-grace` enough room to ride out a
> blip. The cost of being slightly slow to evict a dead node is far lower than the cost of
> evicting a healthy one mid-pause. Size the eviction grace to the longest outage the roster should
> ride through intact, not to a routine restart: an evicted member rejoins as a learner and is a
> voter again only once it has caught up on every partition (after a whole-partition install, minutes),
> and on a three-voter cluster the eviction buys nothing while that window costs the cluster's fault
> tolerance — a 30-second pause of one of the two remaining voters inside it is a 30-second outage.
> Eviction pays off on clusters with spare nodes, where the placement pass re-replicates the evicted
> member's ranges. While evicted members are out, the meta-partition leader logs a Warning once a
> minute. Embedded hosts set the same value through `EmbeddedKahunaOptions.RaftDeadMemberEvictionGrace`.

### Clock offset limit

Each node orders events with a hybrid logical clock (HLC). The HLC follows the wall clock and the highest
timestamp that the node received, and it never goes back. The limit stops one node with a fast wall clock from
moving the HLC of the other nodes. It needs Kommander 1.17.1 or later. It applies in two places:

- Raft refuses a peer message whose timestamp leads the wall clock of the receiver by more than the limit.
- Kahuna refuses a request, a snapshot read or a commit that carries such a timestamp. The request answers
  `MustRetry`. A commit answers as described in the
  [outcome contract](transaction-lifecycle-guide.md#12-outcome-contract), with the class `ClockOffset`. The
  coordinator checks the timestamps that the commit must land above, and the leader of each written partition
  checks the commit timestamp.

Set the same value on every node. A limit must be above 10000 ms, and a lower one fails the start of the node.
Embedded hosts set `EmbeddedKahunaOptions.RaftMaxClockOffset` and
`EmbeddedKahunaOptions.RaftClockOffsetWarnThreshold`. Both options also apply to a standalone node.

These metrics show the state of the clocks:

| Metric | Meaning |
|---|---|
| `raft.clock.peer_offset_ms` | Wall clock of each peer minus the wall clock of this node |
| `raft.clock.hlc_lead_ms` | Lead of the HLC of this node over its own wall clock |
| `raft.clock.out_of_line` | `1` while the node gives up leadership because its wall clock differs from a majority |
| `raft.clock.limit_suspended` | `1` while the node does not enforce the limit, because its own log is past it |
| `raft.clock.refusals_total` | Raft messages refused, by message type and peer |
| `kahuna.clock.refusals_total` | Requests and commits refused, by the source of the timestamp |

The `source` tag of `kahuna.clock.refusals_total` has these values:

| Source | Timestamp |
|---|---|
| `transaction_id` | The id of the transaction that sent the request |
| `snapshot_read` | The timestamp of a snapshot read |
| `replaced_head` | The stamp of the value that a write replaces |
| `commit_floor` | The highest snapshot read that was served over a staged write |
| `commit` | The highest timestamp that a commit must land above, on the coordinator |
| `prepared_commit` | The commit timestamp of a prepare, on the leader of the written partition |
| `watch_frame` | A timestamp of a watch: from a node that serves a part of it, or of a local commit at the opening |

**A node with a wrong wall clock.** Find the peer that stands out in `raft.clock.peer_offset_ms` on the other
nodes, and correct its wall clock. Its HLC stays ahead until real time is within the limit of it. Until then
the node follows but does not lead.

**A coordinator with a fast clock.** Its commits abort with the class `ClockOffset`, and the source
`prepared_commit` counts on the leaders of the written partitions. The warning of such a leader names the
transaction, the partition, the commit timestamp, its lead and the limit. The first number of the timestamp is the
node id of the coordinator: correct the wall clock of that node. A node writes at most one such warning each
second, and the counter counts every refusal.

A coordinator that also leads the written partition does not refuse its own timestamp, because the limit compares a
timestamp with the wall clock of the same node. The other replicas refuse its Raft messages, so it cannot commit
there, and they elect another leader.

**A key that refuses its writes.** The value of the key has a stamp past the limit, so a write to it answers
`MustRetry` with the source `replaced_head`. Reads of the key continue. The key accepts writes again when real
time is within the limit of the stamp. A backup from a cluster with a fast clock can hold such values, and a
restore brings them to a cluster whose clock is correct.

**A cluster whose clock already moved.** An upgrade from a version without the limit can find timestamps from
the future in the log. Each node that restores them suspends the limit, logs an error, and accepts its peers
and its requests as before. The limit is on again when the HLC of the node is within it. A node with an empty
store has nothing to restore, so it needs `--raft-max-clock-offset 0` to join. When
`raft.clock.hlc_lead_ms` on the new node is below the limit, remove the setting and restart the node.

---

## 10. Operational invariants

- **A rolling restart must NOT leave.** Neither `--graceful-leave-on-shutdown` nor
  `POST /v1/cluster/leave` belongs in a restart: leaving is for decommissioning. Restart a node without
  either and the roster is untouched; the node rejoins its partitions when it comes back.
- **A node that left does not come back on its own.** Auto-rejoin exists to rescue a node evicted while
  it was down; it is deliberately suppressed once a node has been asked to leave, so a decommission is
  never quietly undone. Re-admitting the node is a fresh join (§4).
- **You cannot remove the last Voter.** The cluster refuses it (§5). Plan capacity so you never need to.
- **Only Voters count for quorum.** A cluster with 3 Voters and 2 Learners still needs 2 (a majority of
  the *Voters*) to make progress — the Learners don't help quorum until promoted.
- **A join into a long-running cluster can hit the compaction floor** (§8). For re-introducing a
  long-down node, expect to seed it from a backup first.
- **Adding/removing a node does not move your data.** Membership controls *who votes*; which partition
  owns which keys is separate and does not shift when a Voter joins or leaves.
- **Embedded/standalone mode ignores all of this.** The single-node model and its flags are unchanged;
  none of the cluster flags above apply to it.

---

## 11. Mental model

A Kahuna cluster's membership is a consensus-committed roster, changed one node at a time. A new node
joins a running cluster with `--join-existing` (seeding off `--initial-cluster`), enters as a
non-voting Learner, catches up, and is auto-promoted to Voter — quorum never weakened in the process.
A node leaves either politely — asked to over the API (`POST /v1/cluster/leave`, which confirms the
committed removal before you stop the process) or on shutdown via `--graceful-leave-on-shutdown`, both
for decommissioning only, never for restarts — or by being detected dead and evicted via SWIM, with
suspicion and grace windows tuned to absorb transient hiccups. The cluster refuses any change that would remove the last Voter. You watch
all of it with `kahuna-cli --cluster-members`. One failure mode is the compaction
floor: a node that needs log the cluster has already discarded can't catch up by replay alone — seed
it from a recent backup first, then let it join.
