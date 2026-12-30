# Kahuna benchmarking guide

This guide explains how to use **`kahuna-bench`**, the load-testing tool that sends sustained traffic
to a Kahuna cluster and reports latency percentiles (p50–p99.9) and throughput (req/s). It is written
for operators and contributors who want to measure what a deployment can do — or to compare
two builds, two configs, or two hardware profiles.

`kahuna-bench` drives load through the normal `Kahuna.Client`, so it measures the **client-observed**
SLA over the real network and gRPC path — the same path your applications use. It is not a
correctness test (that is the unit/integration suite) and not a server-side profiler (for that, see
the metrics guide).

---

## 1. Install

`kahuna-bench` ships as a .NET global tool.

```
dotnet tool install --global Kahuna.Benchmark
kahuna-bench --connection-source "https://host1:8082,https://host2:8084" --workload mixed --duration 60
```

To build and pack it from a checkout:

```
dotnet pack Kahuna.Benchmark -c Release
dotnet tool install --global --add-source Kahuna.Benchmark/nupkg Kahuna.Benchmark
```

---

## 2. Quick start

```
# 50/50 read-write mix, 128 closed-loop clients, 60s measured + 5s warmup
kahuna-bench -c https://localhost:8082 --workload mixed --duration 60 --concurrency 128

# Pure reads against a 1M-key space
kahuna-bench -c https://localhost:8082 --workload get --key-space 1000000 --duration 30

# Drive a fixed target rate (open-loop) and watch the tail under that load
kahuna-bench -c https://localhost:8082 --workload set --rate 20000 --duration 60
```

A run has three phases, printed as it goes (to stderr when `--format` is `json`/`csv`, so stdout
stays clean — see §7):

1. **Seed** — for `get`/`mixed`, writes up to 100 000 keys so reads have something to find; for
   `sequence`, creates the shared sequence.
2. **Warmup** — `--warmup` seconds of load whose samples are **discarded** (lets caches, JITs and
   connections settle).
3. **Measurement** — `--duration` seconds of load that is recorded and reported.

---

## 3. Workloads

| `--workload` | What each request does |
|---|---|
| `set` | `SetKeyValue` with a random `--value-size` payload. |
| `get` | `GetKeyValue`. A not-found read is counted as a **miss**, not a hit (see §5). |
| `mixed` | Per request, `--read-pct`% reads, the rest writes. |
| `delete` | `DeleteKeyValue`. A key that was not there is counted as a **miss**. |
| `set-many` | One batched request writing `--batch-size` distinct keys (partition-batched write path). |
| `delete-many` | One batched request deleting `--batch-size` distinct keys. |
| `txn` | An interactive transaction that writes `--keys-per-txn` keys, then commits (full working-set 2PC). |
| `txn-get` | A point read the way a SQL consumer issues it: a session, `--keys-per-txn` reads of the same key, a rollback. Each round trip is reported on its own (see §3.2). |
| `bank` | Contended read-modify-write: move one unit between two accounts inside one transaction. |
| `lock` | Acquire then release a lock (`GetOrCreateLock`) — one acquire+release per op. |
| `sequence` | `NextSequenceValue` against a single shared sequence (sequencer hot path). |
| `script` | Runs the transaction script at `--script <path>.4gl` once per op (transaction throughput). |
| `rate-limit` | One admission decision against a per-subject request budget (see §3.1). |

Keys are `bench:{n}` cycled across `--key-space`. A smaller key-space means more contention and more
cache hits; a larger one spreads load and lowers the hit rate.

### 3.1 The `rate-limit` workload

Each request runs the counter that a rate limiter is built from: read the subject's counter, refuse
the caller if it already reached its budget, otherwise write the counter back. The whole decision is
one script transaction, which is the point of the pattern — a read followed by a separate write would
let two callers observe the same count and both be admitted.

`--key-space` is the number of subjects, and each subject gets `--rate-limit-budget` requests per
`--rate-limit-window` milliseconds. Everything above that is refused, so the two flags together
decide how much of the run takes the refusal path. Pick `--durability ephemeral`: a rate-limit
counter is temporary state, and the persistent key space replicates and persists every write.

Two modes:

- `fixed` (the default) gives each subject a counter per quantised window, keyed
  `bench:rate-limit/{subject}/{window-start}`. The budget resets on the window boundary, and the
  counter of the window that just ended expires unread.
- `sliding` keeps one counter per subject, keyed `bench:rate-limit/{subject}`, and pushes its expiry
  out to the full window on every admitted request. This is stricter for a caller that never goes
  quiet, because the counter keeps extending while requests keep arriving.

Two things to know before reading the numbers:

- A refused request is a **miss**, not an error, and misses are excluded from `req/s` and from the
  latency percentiles (§5). In a heavily refused run `req/s` therefore reports the admitted rate,
  which is the budget the flags asked for — add the miss count to get requests served per second.
- Concentrating many workers on few subjects makes concurrent scripts collide on the same counter.
  The loser is answered `MustRetry`, and the client runs it again. A collision therefore shows as a
  higher latency. It becomes an **error** only when the counter stays locked for the whole
  `RetryTimeout`. Raise `--key-space` or lower `--concurrency` to reduce the collisions.

The warmup spends budget like any other traffic. A fixed window recovers on the next boundary, so
this rarely matters; a sliding counter does not, so start the measurement of a sliding run with a
window's worth of quiet or accept that the first requests are refused.

```
# 10 000 subjects, 100 requests each per second, mostly admitted
kahuna-bench -c https://localhost:8082 --workload rate-limit --durability ephemeral \
  --key-space 10000 --rate-limit-budget 100 --rate-limit-window 1000 --duration 60

# 20 subjects and a budget of 5: almost every request takes the refusal path
kahuna-bench -c https://localhost:8082 --workload rate-limit --durability ephemeral \
  --key-space 20 --rate-limit-budget 5 --rate-limit-window 1000 --duration 30
```

---

### 3.2 The `txn-get` workload

A SQL consumer such as CamusDB serves a primary-key `SELECT` as a transaction: it opens a session, reads
the row through that session, and ends the session. The read inside a session is not the same server
path as a plain `get`: it registers on the transaction coordinator before the read and folds its
observation into the working set after it. `txn-get` reproduces that shape and times every round trip
separately, so the rows of the report are the steps of one request:

| Row | Round trip |
|---|---|
| `txnstart` | `StartTransactionSession` |
| `txngetfirst` | the first read of the session (the one that carries the session's first registration), on a key as the seed left it |
| `txngetfresh` | the first read of a session whose key was written just before the session opened (`--read-pct` below 100) |
| `txngetnext` | every later read of the same key in the same session (`--keys-per-txn` minus one per session) |
| `txnrollback` | `Rollback` |
| `set` | with `--read-pct` below 100: the write of the key that precedes the session |

Run it with `--keys-per-txn 1` to make every read a first read, and with `--keys-per-txn 2` to compare
the first read with a second read of the same key. `--read-pct 100` (the default for this comparison)
reads keys as the seed left them; `--read-pct 50` writes the key just before half the sessions, which
puts a not yet flushed revision in front of the read.

On the server, the same request is split by step in the `kahuna.kv.read.stage` histogram (unit
milliseconds, tag `stage`): `register` (the coordinator registration), `confirm` (the quorum-confirmed
leadership check, tagged `lease=hit` when the leader's lease answered it synchronously and `lease=miss`
when the answer was asynchronous: a wait for the leader's applied frontier under a fresh lease, which a
read keeps only while an unapplied entry of the leader can change its key, or an executor read-index
round when the lease had lapsed; `kahuna.kv.read.undelivered_key` counts the reads that kept that
wait), `actor` (the step that reads the value, tagged
`path=published` when the owning actor's published head record answered it on the caller's thread and
`path=actor` when a mailbox round trip did; see the caching guide for what makes a read eligible),
`complete` (the fold of the observation into the working set), and `total` (the whole get, tagged
`path=registered` for a session read and `path=direct` for a plain `get`). A session read that goes whole
to another node, because that node leads the coordinator partition and the key, records `total` on the node
that sent it and the other stages on the node that served it. A read that took the actor
path is also recorded in the `kahuna.kv.read.fallback` histogram (unit milliseconds, tag `reason`)
under the guard that kept the published record from answering, with the time of the `actor` step as
its value. The caching guide lists the reasons. The confirmation of the other operations of a
transaction is in the `kahuna.kv.mutation.confirm` histogram (unit milliseconds, tags `op` and `lease`):
`staged_write`, `lock_grant`, `lock_release`, `commit_check` and `ticket`. The dashboard metrics
endpoint (`/v1/dashboard/metrics`) serves it beside the write-path series, so Δtotal/Δcount over a
scrape window gives the mean of each step. The collector behind that endpoint folds each sample into a
per-processor stripe without a lock, so scraping this series costs the leader about 20 to 40 ns per
sample; a scraped and an unscraped run of the plain `get` at 128 workers agree on reads/s and p99 within
run-to-run noise.

```sh
# Every read is a session's first read; keys as seeded
kahuna-bench -c http://localhost:8087 --workload txn-get --keys-per-txn 1 --read-pct 100 \
  --key-space 2000 --concurrency 128 --txn-locking optimistic --duration 180

# First read against second read of the same key, half the keys freshly written
kahuna-bench -c http://localhost:8087 --workload txn-get --keys-per-txn 2 --read-pct 50 \
  --key-space 2000 --concurrency 128 --txn-locking optimistic --duration 180
```

### 3.3 The log cost of a durable commit

The `bank` and `txn` workloads commit durable transactions. The server splits the cost of each commit
into log entries and apply time. These server options select the record shape of a commit:

| Server option | Effect |
|---|---|
| `--durable-materialize-on-resolve true` | The settle installs the committed values. No materialization record is written. |
| `--one-phase-apply-time-validation true` | A transaction that reads keys can take the one-phase commit in a group of several nodes. |
| `--durable-merge-adjacent-settles true` | The settles that are adjacent in one batch of the write scheduler go into one log entry. |
| `--durable-one-phase-bundle-entry true` | The record init, the prepare and the decision of a one-phase commit go into one log entry. |
| `--durable-staged-commit true` | A commit over several partitions answers after one durable round. The decision keeps its log entry, and the client does not wait for it. The option needs `--one-phase-apply-time-validation true`. |

Set each option to the same value on every node. The durable settlement guide gives the upgrade
order of the first option, and the transaction lifecycle guide gives the rules of the second.

Read these series from the dashboard metrics endpoint (`/v1/dashboard/metrics`) of the leader of
the partition. Take the difference of two scrapes, and divide it by the commits of the same window:

| Series | What it gives for each commit |
|---|---|
| `kahuna.kv.write.stage_entries{stage}` | The log entries by the stage that produced them: `one_phase`, `record_init`, `prepare`, `re_prepare`, `decision`, `materialize`, `settle` and `other`. |
| `kahuna.kv.write.admitted{class}` | The submissions to the write scheduler, by admission class. |
| `kahuna.kv.write.settle_runs` | A histogram with one sample for each batch that carries a settle. The sample is the number of groups of settle submissions that are adjacent in the batch. |
| `kahuna.kv.write.settles_merged` | The settle submissions that a merged settle entry carried. A settle stays one submission when it is merged, so `kahuna.kv.write.admitted` does not change. |
| `kahuna.kv.apply.entries{type}` | The entries that the ordered apply path applied, by type: `kv`, `record`, `prepare`, `settle`, `bundle`, `receipt` and `other`. An intent delta with a prepare counts as `prepare`, and one with no prepare counts as `settle`. |
| `kahuna.kv.apply.ms{type}` | The time of the synchronous apply of those entries, by type. The node reads the clock for it only while a listener collects the series; the collector of the dashboard endpoint of a server is such a listener. |
| `kahuna.durable_tx.one_phase_bundle_guard_fallbacks` | The one-phase commits that the leader proposed as three entries with the bundle entry on, because a replica had not confirmed the type. |

`kahuna.kv.apply.ms{type}` divided by `kahuna.kv.apply.entries{type}` is the mean apply time of one
entry of that type. The entries of one partition apply in order on one thread, so this time is on
the path of every commit of the partition. A follower counts the same entries as the leader.

Compare these ratios between two builds or two option sets, and not the rates. The placement of the
partition leaders changes in each start of a cluster, and it changes the rate. Compare the rates
only when the leader of each partition is on the same node in each run.

```sh
# The same bank load with and without the settle install
kahuna-server ... --durable-materialize-on-resolve false
kahuna-bench -c http://localhost:8087 --workload bank --concurrency 64 --duration 120

kahuna-server ... --durable-materialize-on-resolve true
kahuna-bench -c http://localhost:8087 --workload bank --concurrency 64 --duration 120
```

## 4. Flag reference

| Flag | Default | Meaning |
|---|---|---|
| `-c, --connection-source` | (required) | Comma-separated endpoints, e.g. `https://h1:8082,https://h2:8084`. |
| `--workload` | `mixed` | `set` \| `get` \| `mixed` \| `delete` \| `set-many` \| `delete-many` \| `txn` \| `txn-get` \| `bank` \| `lock` \| `sequence` \| `script` \| `rate-limit`. |
| `--duration` | `30` | Measured window, seconds (excludes warmup). |
| `--warmup` | `5` | Warmup seconds; samples discarded. |
| `--concurrency` | `64` | Concurrent workers (closed-loop) / consumers (open-loop). |
| `--rate` | `0` | Target req/s. `0` = closed-loop; `>0` = open-loop at this rate (§6). |
| `--key-space` | `10000` | Number of distinct keys cycled through. |
| `--value-size` | `128` | Write payload size, bytes. |
| `--read-pct` | `50` | For `mixed`: percent reads. For `txn-get`: percent of sessions that read the key as it was left; the rest write it just before the session opens (§3.2). |
| `--keys-per-txn` | `4` | For `txn`: keys written per transaction. For `txn-get`: reads of the same key per session (§3.2). |
| `--txn-locking` | `pessimistic` | For `txn`, `txn-get` and `bank`: `pessimistic` \| `optimistic`. |
| `--durability` | `persistent` | `persistent` \| `ephemeral`. |
| `--script` | — | Path to a `.4gl` script for `--workload script`. |
| `--rate-limit-mode` | `fixed` | For `rate-limit`: `fixed` \| `sliding` (§3.1). |
| `--rate-limit-budget` | `100` | For `rate-limit`: requests one subject may make per window. |
| `--rate-limit-window` | `1000` | For `rate-limit`: window length, milliseconds. |
| `--rate-limit-grace` | `100` | For `rate-limit`: milliseconds added to a fixed-window counter's expiry so it cannot lapse just before its window ends. Ignored in `sliding` mode. |
| `--timeout` | `10` | Per-request timeout, seconds. Also sets the latency histogram ceiling (timeout × 1.5). |
| `--format` | `console` | `console` \| `json` \| `csv` (§7). |
| `--output` | stdout | File path for `json`/`csv`. |
| `--insecure` | `false` | Skip TLS validation (auto-enabled for all-localhost endpoints). |
| `--no-request-frames` | `false` | Send every key-value request as its own stream message. By default the client sends the requests that are waiting together as one message when the node announces that it reads such messages; this switch is for A/B runs of that behaviour. See the [gRPC request frames guide](grpc-request-frames-guide.md) for measured results. |
| `--transport` | `grpc` | `grpc` \| `native` \| `native-protobuf`. The native transports send the unary key/value, lock and sequence operations over the native client protocol and all other operations over gRPC. `native` sends single-key set and get in the binary layout. `native-protobuf` sends them as protobuf envelopes. See the [native client protocol guide](native-client-protocol-guide.md). |
| `--native-port` | `0` | For the native transports: the port of the native listener on the host of each endpoint. `0` asks each node for the native endpoint that it advertises. |
| `--native-tls` | `false` | With `--native-port`: open TLS on the native connections (a `--native-ports` listener). Without it, the connections are plain TCP (a `--native-cleartext-ports` listener). |
| `--seed` | `0` | RNG seed for reproducible key/value selection (`0` = time-based). |

---

## 5. Reading the output

```
 Operation     Count    req/s    p50    p90    p95    p99   p99.9    max   mean  errors  misses
 ────────────────────────────────────────────────────────────────────────────────────────────
 get       1,842,301   30,705   0.9ms  1.8ms  2.1ms  6.4ms   18ms   41ms  1.1ms      0   2,940
 set       1,838,902   30,648   1.3ms  2.6ms  3.0ms  9.1ms   27ms   63ms  1.7ms     12       0
 ────────────────────────────────────────────────────────────────────────────────────────────
 TOTAL     3,681,203   61,353   1.1ms  2.2ms  2.6ms  7.8ms   22ms   63ms  1.4ms     12   2,940
```

- **Count / req/s** — successful requests and successes per measured second. Misses, errors and
  timeouts are **not** in `req/s`.
- **p50…p99.9, max** — latency percentiles over **successful** requests only. The tail (p99/p99.9)
  is what matters for an SLA; a great p50 with a bad p99 means real users still see stalls.
- **mean** — success-weighted average latency. Compare to p50: mean ≫ p50 signals a heavy tail.
- **errors** — failed requests (exceptions / non-success responses). In the **console** table this
  column **includes timeouts**; the JSON/CSV output reports `errors` and `timeouts` as separate
  fields. So console `errors` = JSON `errors + timeouts`.
- **misses** — requests the server answered correctly with "nothing here". Two workloads report it:
  - `get` / `mixed` / `delete` — a read that found no value. High misses usually means the
    key-space is larger than what was seeded (seeding caps at 100 000 keys): the benchmark is reading
    keys that were never written, and the server is answering correctly.
  - `lock` — an acquisition the server answered `Busy`, because another owner held the resource.
    The `lock` workload does not wait, so it gives up at once. This is contention, not a fault, so
    it is not an error. Lower the concurrency or raise the key-space to reduce it.
  - `rate-limit` — a request the limiter refused, because the subject had already spent its budget.
    This is the limiter working, not a fault, so it is not an error. In a run tuned to refuse most
    traffic the miss count is far larger than the success count, and `req/s` then reports the
    admitted rate rather than the rate the server served (§3.1).

  A miss is excluded from the latency percentiles, so the histogram describes successful
  operations only.

**Live status line** (console format only) updates once per second during the run:

```
  elapsed  12s/60s  in-flight   128  rps   61,420  p99   7.9ms
```

`p99` here is the rolling p99 over the last second, so you can watch the tail react to load in real
time. The final table is the authoritative result.

**Native transport report** (`--transport native` and `native-protobuf`) comes after the final table:

```
Native transport
  https://localhost:8082           tls://localhost:8090             native    1,842,301   gRPC fallback            0
```

Each line gives the gRPC URL of a node, the native endpoint in use, the requests sent on native connections
and the requests that went through gRPC because the node had no native endpoint. Operations that the native
protocol does not carry (section 2.2 of the [native client protocol guide](native-client-protocol-guide.md))
are not in these counts. The benchmark exits with code 2 when no request went over a native connection, or
when one or more requests went through gRPC. A CI job that compares the transports must check the exit code,
because the result table of such a run does not measure the native protocol.

---

## 6. Closed-loop vs open-loop

**Closed-loop (`--rate 0`, default).** `--concurrency` workers each loop "send a request, wait for
the reply, send the next." Throughput is whatever those N clients can extract. This answers *"how
fast can N clients go?"* — but under saturation it **understates the tail**: while the server is
slow, a closed-loop client isn't sending, so the slow period is under-sampled. This is
**coordinated omission**.

**Open-loop (`--rate > 0`).** Requests are scheduled at a fixed cadence (`1 / rate`), each stamped
with an **intended start time**, and latency is measured from that intended start — not from when
the request got dispatched. If the server stalls, the backlog of requests that *should*
have gone out is counted as latency, so the tail reflects true server lag. Use open-loop with a
target `--rate` when you have an SLA throughput in mind and want an honest p99 at that rate.

Rule of thumb:
- *"What's the max throughput of this cluster?"* → closed-loop, raise `--concurrency` until req/s
  plateaus.
- *"At 20k req/s, what tail latency do users see?"* → `--rate 20000` and read p99/p99.9.

> If the open-loop p99 explodes while achieved req/s sits below `--rate`, the server can't sustain
> that rate — the tool is correctly surfacing saturation rather than hiding it.

---

## 7. JSON / CSV output for CI

`--format json` and `--format csv` emit a machine-readable record so CI can trend p99 and req/s
across commits. In these modes the banner and progress go to **stderr** and only the record goes to
**stdout**, so piping works:

```
kahuna-bench -c https://localhost:8082 --workload mixed --duration 30 --format json | jq '.aggregate.p99Ms'

kahuna-bench -c https://localhost:8082 --workload get --duration 30 --format csv --output run.csv
```

Field names are stable (`p50Ms`, `p99Ms`, `p999Ms`, `meanMs`, `rps`, `errors`, `timeouts`,
`misses`, …) and the JSON record carries the full run `parameters`, so a stored result is
self-describing. JSON and CSV report `errors` and `timeouts` separately (unlike the console table,
§5).

---

## 8. Tips and caveats

- **Warm up, and run long enough.** Defaults (5s warmup, 30s measure) are a floor; for stable tails
  prefer 10s+ warmup and 60s+ measurement.
- **Latencies above `--timeout` × 1.5 are clamped** in the histogram. The default 10s timeout gives a
  15s ceiling, which covers everything a 10s-timeout request can produce. If you raise `--timeout`,
  the ceiling tracks it automatically.
- **`get` benchmarks measure a hit/miss mix** when `--key-space` exceeds the seeded 100 000 keys —
  watch the `misses` column. Keep the key-space at or below the seed cap for a pure-hit read test.
- **Localhost runs disable TLS validation automatically** (the banner prints `tls: disabled
  (localhost)`); use `--insecure` to force it for non-localhost self-signed certs.
- **Open-loop at high rates spins a thread** to pace sub-millisecond intervals accurately. This is
  expected; budget one extra core for the generator on high-rate runs.
- **Benchmark from a separate machine** (or at least a machine that isn't also running the cluster
  under test) so the load generator doesn't compete with the server for CPU and skew the numbers.
- **The thread pool minimum of the node changes throughput.** The server option `--thread-pool-min-threads`
  sets it, and the default 0 keeps the runtime minimum, which is the CPU core count. With a minimum far above
  the core count, bursts of requests add threads that stay idle or spin. On an 8-core node, a minimum of 256
  cost 9 % to 16 % of the read and write throughput. Use the same value for the two builds of a comparison.

---

## 9. Reproducible runs

For comparing two builds, pin everything that varies:

```
kahuna-bench -c $ENDPOINTS --workload mixed --read-pct 50 \
  --duration 60 --warmup 10 --concurrency 128 \
  --key-space 100000 --value-size 256 --seed 42 \
  --format json --output build-A.json
```

`--seed` fixes the key/value selection so two runs exercise the same keys; diff the resulting JSON
records (e.g. `.aggregate.p99Ms`, `.aggregate.rps`) to attribute a regression to the build rather
than to run-to-run noise.
