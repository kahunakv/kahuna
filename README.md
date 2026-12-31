# 🦎 Kahuna

<img width="946" height="693" alt="cli" src="https://github.com/user-attachments/assets/4ee77393-a0f0-48a3-b1e0-836dbf6cf3b0" />

Distributed systems are difficult to build correctly. Execution can be non-deterministic. Edge cases are hard to predict. These factors make it difficult to reason about correct solutions.

Kahuna is an open-source project. It gives developers ready-made solutions for three common problems in distributed systems:

- Distributed locking with fencing tokens and leases
- Consistent key/value store with transactions and watchers
- Distributed sequencer for ordered IDs

### **Distributed Locking**

Multiple nodes or processes often need access to the same resource. Kahuna synchronizes that access to prevent race conditions and to keep data consistent.

[More](https://kahunakv.github.io/docs/distributed-locks)

### **Distributed Key/Value Store**

Kahuna stores and retrieves structured data across a cluster. The store is fault-tolerant and has high throughput. Use it for metadata, caches, or application state.

[More](https://kahunakv.github.io/docs/distributed-keyvalue-store)

### **Distributed Sequencer**

Kahuna generates globally ordered identifiers. Distributed databases, message queues, and event-driven systems use these identifiers to order their operations.

[More](https://kahunakv.github.io/docs/distributed-sequencer)

### **User-Defined Functions**

Kahuna Script can call custom C# functions registered by the operator or embedded host. This is useful when a .NET application needs cluster-side business logic without adding extra client round trips or moving the decision outside the transaction.

[More](https://kahunakv.github.io/docs/scripts/user-defined-functions)

### **Distributed Rate Limiting**

Kahuna.Client includes fixed-window, sliding-window, token-bucket and concurrency rate limiters that keep their budgets in Kahuna, so every replica of an application spends one budget. They are standard .NET `RateLimiter` classes, and the Kahuna.Client.AspNetCore package adds them to the ASP.NET Core rate-limiting middleware with `options.AddKahunaFixedWindowLimiter(...)` and similar methods.

[More](docs/distributed-rate-limiting-guide.md)

These capabilities work together. They give you a foundation for reliable and scalable distributed applications.

> _Kahuna_ is a Hawaiian word for an expert in any field.
Historically, it referred to doctors, surgeons, dentists, priests, ministers, and sorcerers.

Read the [documentation](https://kahunakv.github.io/) for architecture details, installation steps, and usage examples.

Repository guides cover [storage engines and extensions](docs/storage-engines-guide.md),
[embedding and startup](Kahuna.Core/Embedding/README.md),
[batched point and range probes](docs/batched-probes-guide.md),
[transaction sessions](docs/reusable-transaction-coordinator-guide.md),
[key-value watch streams](docs/keyvalue-watch-streams-guide.md),
[follower reads](docs/follower-reads-guide.md),
[script expression semantics](docs/script-expression-semantics-guide.md), and
the experimental [native client protocol](docs/native-client-protocol-guide.md).

## Installation

On macOS or Linux, install with [Homebrew](https://brew.sh). The package installs the server
(`kahuna-server`) and the command-line client (`kahuna-cli`). It carries its own .NET runtime, so
you do not need to install .NET:

```bash
brew install kahunakv/tap/kahuna
brew services start kahuna   # run a standalone node in the background, and again at login
kahuna-cli                   # connects to the service on http://127.0.0.1:8083
```

The service stores its data in `$(brew --prefix)/var/kahuna/data` and its write-ahead log in
`$(brew --prefix)/var/kahuna/wal`. Its log is `$(brew --prefix)/var/log/kahuna.log`. The service
starts the node with the default options. To pass options, run `kahuna-server` in a shell, as
described below.

Kahuna also ships as a .NET global tool. The tool targets .NET 10. When .NET 10 is not installed, it
runs on .NET 11. With the [.NET 10 or .NET 11 runtime or SDK](https://dotnet.microsoft.com/download)
installed:

```bash
dotnet tool install -g Kahuna.Server
kahuna-server
```

With no arguments, `kahuna-server` starts a standalone node on two listeners:

| Port | Protocol | Serves |
|---|---|---|
| 8081 | HTTP/1.1, HTTP/2, HTTP/3 | REST and gRPC |
| 8083 | cleartext HTTP/2 (h2c) | gRPC only |

These are the same ports that `scripts/run-standalone.sh`, the standalone container image and the
`kahuna-cli` default endpoint use, so every example in this repository reaches the node.

Port 8083 exists because a gRPC client cannot negotiate HTTP/2 on the plain HTTP port without
TLS. It carries no encryption and no authentication, so keep it on a trusted network. Pass
`--grpc-cleartext-ports <port>` to move it to another port.

The node stores key-value data and the Raft write-ahead log under the per-user data directory:

- Linux / macOS: `~/.local/share/kahuna`
- Windows: `%LOCALAPPDATA%\kahuna`

The node prints both paths at startup. Set `KAHUNA_HOME` to change the location. You can also
pass `--storage-path` or `--wal-path` directly.

A node started this way serves cleartext only. HTTPS binds on a third port, 8082, only when you
supply a certificate:

```bash
kahuna-server --https-certificate /path/to/certificate.pfx
```

With a certificate, the node does not bind the cleartext ports 8081 and 8083. Pass
`--allow-plaintext-listener` to keep them. To authenticate traffic between nodes with mutual TLS, see
[docs/node-transport-security-guide.md](docs/node-transport-security-guide.md).

A node that joins a cluster does not bind the cleartext gRPC port. Ask for it explicitly:

```bash
kahuna-server --initial-cluster host2:8081 host3:8081 --grpc-cleartext-ports 8083
```

The command-line client is a separate tool:

```bash
dotnet tool install -g Kahuna.Control
kahuna-cli
```

In a script, pass one command as an option, or send commands through a pipe. Each line of the pipe is
one command, and the client exits at the end of the input. `run <file>` runs a script of several lines.

```bash
kahuna-cli --set greeting --value hello
printf 'set a "1"\nget a\n' | kahuna-cli
```

| Exit code | When |
|---|---|
| 0 | Every command ran. A read that finds no value, and a conditional `set` that does not apply, are answers and not failures. |
| 1 | A command failed. For example, the server did not answer, the lock was not acquired, extended or released, or the script ended with a rollback. |
| 2 | The command line is not valid. |

A failed command in a pipe does not stop the later commands. A session at a terminal exits with 0 after a
failed command, because its message is on the screen.

The NuGet libraries (`Kahuna.Client`, `Kahuna.Client.AspNetCore`, `Kahuna.Core` and `Kahuna.Shared`)
target .NET 10 and .NET 11.

For a multi-node cluster, or to build from source, see the Docker images under `docker/` and the
scripts in `scripts/`.

## Architecture

<img width="838" height="578" alt="architecture" src="https://github.com/user-attachments/assets/fea5e105-29b4-4713-bfbe-bdd097ac3a1e" />


### Distributed Storage Engine

Kahuna is a scalable, fault-tolerant distributed system. It combines lock management, key-value
storage, and a sequencer.

Data is organized into partitions. A partition is an independent shard that can be distributed
across the node cluster. The system moves and manages each partition independently.

Kahuna uses Multi-Version Concurrency Control (MVCC). MVCC keeps multiple versions of each value.
This makes snapshot isolation possible: read operations return consistent data even while
concurrent writes change the same keys. MVCC eliminates read-write conflicts that would otherwise
reduce throughput.

### Raft-Based Consensus

Each partition has its own Raft group. Raft is a consensus protocol. It replicates all changes
across multiple nodes and provides fault tolerance and high availability.

Within each Raft group, one node is elected leader. The leader coordinates all write operations
for its partition. Every write becomes a log entry. The leader replicates each log entry to
follower nodes. This process keeps data consistent across all nodes that hold a given partition.

### Transactional Model

Kahuna combines a two-phase commit (2PC) protocol with MVCC. A transaction proceeds in two phases:

1. **Prewrite** — the system acquires locks on the affected keys and records tentative writes.
2. **Commit** — the system finalizes the changes across replicas. The transaction completes
   atomically.

Kahuna supports two concurrency control modes:

- **Optimistic** — transactions read from a consistent snapshot. The system checks for conflicts at
  commit time. This mode is faster when conflicts are rare.
- **Pessimistic** — the system acquires locks before it modifies keys. This mode prevents conflicts
  on contended keys.

### Scalability and Fault Tolerance

Kahuna scales horizontally through dynamic partition management. Partitions split and redistribute
across nodes automatically to balance load. More nodes give proportionally more capacity.

Raft-based replication ensures high availability. The system continues to operate when individual
nodes fail. Data stays accessible through replicas. The recovery process restores consistency
after failures and does not lose committed transactions.

### Performance Optimizations

Kahuna maintains strong consistency through Raft. It also applies several optimizations. Where
appropriate, asynchronous replication reduces read latency without a loss of consistency.

Background processes run compaction and garbage collection continuously. These processes reclaim
storage space and memory. They remove obsolete data versions that the system no longer needs for
transaction isolation or recovery.

---

## Running Tests

The `Kahuna.Client.Tests` project holds end-to-end tests that connect to a live Kahuna cluster.
Start the Docker cluster before you run those tests:

```bash
docker compose -f docker/local.yml up -d
```

The client tests expect HTTPS endpoints on:

```text
https://localhost:8082
https://localhost:8084
https://localhost:8086
```

Then run the tests:

```bash
dotnet test Kahuna.Client.Tests/Kahuna.Client.Tests.csproj
```

When you finish, stop the cluster:

```bash
docker compose -f docker/local.yml down
```

The `Kahuna.Server.Tests` project uses embedded, in-process nodes. It does not need the Docker
cluster:

```bash
dotnet test Kahuna.Server.Tests/Kahuna.Server.Tests.csproj
```

GitHub Actions starts the server cluster before it runs the end-to-end suite. The startup script
is `scripts/run-server.sh`.

---

## Tested with Jepsen tools

Kahuna is tested with the open-source tools of the [Jepsen](https://jepsen.io/) project. The test
suite lives at [kahunakv/kahuna-jepsen](https://github.com/kahunakv/kahuna-jepsen). It runs client
operations against a cluster of five or six nodes, injects faults, and checks the recorded history
of the operations.

The suite uses these tools:

- **[Jepsen](https://github.com/jepsen-io/jepsen):** the test framework. It installs Kahuna on the
  nodes, generates the client operations, injects the faults, and records the history.
- **[Knossos](https://github.com/jepsen-io/knossos):** the linearizability checker. It checks
  compare-and-set registers on the key/value store.
- **[Elle](https://github.com/jepsen-io/elle):** the transaction isolation checker. It checks the
  serializability of interactive transactions with list appends.

The suite adds its own Jepsen checkers for the other guarantees:

- **Locks:** mutual exclusion, and fencing tokens that never go back and that increase when a lock
  changes owner.
- **Sequences:** no value is handed out twice.
- **Snapshots:** a pinned snapshot always returns the same data.

The faults are network partitions, process kills, process pauses, membership changes, replica moves,
and range splits and merges. The suite can also inject clock skew. That fault is off by default,
because it changes the clock of the host.

A GitHub Actions workflow in that repository runs the suite each night.

## Deterministic Simulation Testing (DST)

Kahuna is also tested with deterministic simulation testing (DST). A DST run starts a cluster of three
Kahuna nodes in one test process, on the simulation layer of
[Kommander](https://github.com/kahunakv/kommander). The network, the Raft logs, the disks and the
clocks are simulated. One scheduler decides the order in which messages, timers and storage
operations complete, and a seed fixes each choice that it makes. A call between a client and a
node, or between two nodes, ends for its caller at its deadline or when the target node crashes, as
on a real network.

Each seed generates a plan: a list of client operations and faults that the runner applies to the
cluster, one step at a time.

- **Workloads:** register reads and writes, list appends, list appends under range locks, bank
  transfers and balance reads in transactions, snapshot reads and writes, distributed locks, and
  sequences.
- **Faults:** node crashes, restarts and pauses, network isolation, blocked links, lost replies,
  duplicate requests, slow disks, failed disk writes, full disks, slow Raft logs, clock skew,
  leader transfers, and crashes of a transaction coordinator before, inside and after the durable
  round of its commit.
- **Topology changes:** range splits, range merges, and trims and restores of replica sets.

After the last action, the runner repairs every fault and waits until the cluster converges. Then it
checks the results:

- **History checks:** register linearizability, list-append consistency, the bank balance invariant,
  consistent snapshot cuts, lock mutual exclusion, and the values the sequencer hands out.
- **State invariants:** every replica holds the same data, no transaction intent stays unresolved,
  every node holds the same range map, every replica set is complete, store revisions never go
  back, a lock has one owner at a time, a node that keeps the leadership of a partition keeps the
  range locks of the transactions that still run, and a call that its caller stopped waiting for
  still ends on a node that runs.

The simulation runs in two places:

- On each push, the `DSTSmoke` test category runs one generated plan and replays each plan of the
  regression corpus in `Kahuna.Server.Tests/Simulation/Regressions`.
- Each night, the Simulation Seed Search workflow (`.github/workflows/dst-nightly.yml`) runs 40
  generated plans. For a failed seed, it writes the plan and the journal of the run, replays the
  plan, and shrinks it to a shorter plan that still fails. A plan that found a bug goes into the
  regression corpus with the fix.

A replay runs the same actions in the same order. Some steps still wait on real time, so a failure
that depends on timing can need more than one replay. The seed search reports how many of its
replays failed.

To run the simulation tests locally:

```bash
# The plans that run on each push
dotnet test Kahuna.Server.Tests/Kahuna.Server.Tests.csproj --filter "Category=DSTSmoke"

# A seed search: 20 seeds from seed 1000, with 80 actions in each plan
KAHUNA_DST_SEEDS=20 KAHUNA_DST_FIRST_SEED=1000 KAHUNA_DST_ACTIONS=80 \
  dotnet test Kahuna.Server.Tests/Kahuna.Server.Tests.csproj \
  --filter "FullyQualifiedName~SeedSearch_EveryGeneratedPlanPasses"

# A replay of one plan file, with the node logs from Warning up
KAHUNA_DST_PLAN=/absolute/path/to/random-seed-1003.plan.txt KAHUNA_DST_LOG=Warning \
  dotnet test Kahuna.Server.Tests/Kahuna.Server.Tests.csproj \
  --filter "FullyQualifiedName~ReplayPlanFile_Passes"
```

An even seed runs with the staged commit on (`--durable-staged-commit`), and an odd seed runs with it
off. `KAHUNA_DST_STAGED=1` or `0` sets it for every seed. The end of the test output tells how many
commits took the staged round and how they ended.

`KAHUNA_DST_WAITING_TRANSFERS_ONLY=1` runs only transfers whose writes wait for their key on the leader, with the
node, call and range faults. With `KAHUNA_DST_WAITING_LOCKS_ONLY=1` a part of these transfers takes range locks that
wait, and has no read validation. The end of the test output tells how the waits ended.

A seed search writes its plans, journals and shrunk plans to `Kahuna.Server.Tests/TestResults/dst`.

---

## Kubernetes Operator

The [Kahuna Kubernetes Operator](https://github.com/kahunakv/kahuna-k8s-operator) automates
deployment and management of Kahuna clusters on Kubernetes. It provisions clusters, scales them,
and manages their lifecycle through a custom resource definition. You can run Kahuna as a native
Kubernetes workload.

> **Note:** This operator is in alpha. APIs and behavior can change between releases.
>

## Web Dashboard

<img width="1296" height="860" alt="webui" src="https://github.com/user-attachments/assets/b05b1159-9ea5-4957-aa60-ab8e745cf17b" />

---

## Contributing

We welcome contributions from the community. For detailed guidelines,
refer to our [CONTRIBUTING.md](CONTRIBUTING.md) file.

---

## License

Kahuna is licensed under the MIT License. See the [LICENSE](LICENSE) file for details.
