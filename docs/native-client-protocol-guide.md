# Kahuna native client protocol guide

The native client protocol is a second client transport. It sends binary frames over TCP, with no HTTP/2
layer. Single-key set and get use a fixed-width binary layout. The other unary operations of key/values,
locks and sequences use the protobuf messages of the gRPC batch stream inside a native frame. All other
operations stay on gRPC.

This guide has three parts:

- [Operator guide](#1-operator-guide): the listener options of a node.
- [Client guide](#2-client-guide): how a .NET client selects the transport and what it does on failure.
- [Wire reference](#3-wire-reference): the frame format, the opcodes and the message layouts.

The measured results are in [section 4](#4-measured-results).

---

## 1. Operator guide

### 1.1 Listener options

| Flag | Default | Meaning |
|---|---|---|
| `--native-ports` | none | Ports for the native protocol with TLS. They use `--https-certificate` and the client certificate policy of the HTTPS client listeners. The node refuses to start when these ports are set without an HTTPS certificate. |
| `--native-cleartext-ports` | none | Ports for the native protocol without TLS and without authentication. The rule of `--allow-plaintext-listener` applies, as for `--http-ports` and `--grpc-cleartext-ports`. |
| `--advertised-native-endpoint` | empty | The native endpoint that the node gives to clients. See section 1.2. |
| `--native-max-requests-in-flight` | `4096` | The number of answers that one native connection can owe its client. At this bound the node stops reading the connection until it sends answers. The minimum is 1. |
| `--native-idle-timeout-ms` | `300000` | The time that a native connection can stay without a request. After it, the node sends `GoAway` and closes the connection. `0` turns the limit off. |

A native listener is never the cluster listener. It serves client operations only. No opcode reaches an
operation that only a peer node can call.

`--max-concurrent-connections` applies to the native listeners, as to every Kestrel listener.

### 1.2 Advertised endpoint

Each node gives its native endpoint in the cluster membership answer (`LocalNativeEndpoint`) and in the
routing metadata answer. The format is `tls://host:port` or `tcp://host:port`. An empty value means that the
node has no native listener.

The node resolves the value as follows:

1. A value of `--advertised-native-endpoint` with `tls://` or `tcp://` is used as given. This includes a
   `tcp://` value on a node that binds no cleartext port, because the value can name a proxy.
2. A bare `host:port` value gets `tls://` when `--native-ports` is set, and `tcp://` when it is not.
3. Another scheme, for example `https://`, stops the node at startup.
4. With no value, the node uses its first TLS native port, or else its first cleartext native port that it
   binds. The host is the host of `--advertised-client-endpoint`, or else `--raft-host`.
5. With no native port that the node binds, the node gives no native endpoint.

The node does not bind its cleartext ports when it has an HTTPS certificate and `--allow-plaintext-listener`
is not set. Rule 4 skips these ports, so a client never gets an endpoint that refuses its connects.

Set `--advertised-native-endpoint` when clients reach the node through an address that is not its own, for
example through NAT or a mapped container port. `docker/local.yml` sets `tls://localhost:8090`,
`tls://localhost:8091` and `tls://localhost:8092`, because the clients of the Docker tests run on the host.

### 1.3 Shutdown and leave

At a graceful stop and at a cluster leave, the node sends `GoAway` on each native connection. After
`GoAway`, the node refuses new requests on that connection with the `Refused` error. It completes the
requests in flight and closes the connection when the client closes it, or at the latest after the drain
time (5 seconds). The client sends a refused request again on a new connection.

At the end of the drain time, the node aborts the connection. It reads and dispatches no more frames, it
ends every wait of the connection (a socket write to a client that does not read included), and it cancels
the token of each handler that still runs. A cancelled handler behaves as a gRPC handler whose client
disconnected: the operation can complete, and its answer is dropped. The same drain applies to the `GoAway`
of the idle limit.

### 1.4 Metrics

The node adds these instruments to the `Kahuna` meter:

| Instrument | Meaning |
|---|---|
| `kahuna.native.connections` | Open native connections. |
| `kahuna.native.frames_received`, `kahuna.native.frames_sent` | Frames in each direction. |
| `kahuna.native.bytes_received`, `kahuna.native.bytes_sent` | Bytes in each direction. |
| `kahuna.native.requests_in_flight` | Requests that a handler runs now. |
| `kahuna.native.protocol_errors` | Protocol errors, with the error code as a tag. |
| `kahuna.native.frames_per_write` | Answers in each socket write. This shows the burst size, which decides the throughput. |

The client meter `Kahuna.Client.Native` has the same counts and also `late_answer_slots`: the slots that
wait for the answer of a caller that left.

---

## 2. Client guide

### 2.1 Select the transport

```csharp
KahunaOptions options = new() { Transport = KahunaTransport.Native };
KahunaClient client = new("https://node1:8082", options: options);
```

The URL stays the gRPC URL of the node. The client reads the native endpoint of each node from the
membership answer of that node and keeps it. Section 2.3 gives the rules for a new check. The default
transport is gRPC.

| `KahunaOptions` property | Default | Meaning |
|---|---|---|
| `Transport` | `Grpc` | `Native` selects the native transport. |
| `NativeConnectionsPerEndpoint` | `1` | Native connections to each node. Requests go to them in turn. |
| `NativeMaxRequestsInFlight` | `4096` | Requests in flight on one connection. The connection uses the smaller of this value and the value of the node. A caller above the bound waits without a blocked thread. |
| `NativeSendBufferBytes` | 4 MiB | Bytes that wait for the socket on one connection. A caller above the bound waits for the send loop. |
| `NativeKeepAliveInterval` | 30 s | Time without a whole frame from the node before the client sends `Ping`. |
| `NativeKeepAliveTimeout` | 10 s | Time for an answer to the `Ping`: the `Pong` with its token, or any other whole frame. Without it, the client fails the connection. |
| `NativeLateAnswerSlotLimit` | `1024` | Slots that wait for a late answer on one connection. Above this count, or when the late slots hold every admission of the connection, the client stops new requests on the connection and opens a new one. `0` drains the connection at the first late slot. |
| `DefaultOperationTimeout` | 30 s | The time limit of a request without a cancellation token. See section 2.4. |

The TLS settings of `KahunaOptions` (trusted server thumbprints and the insecure validation switch) apply to
the native connections too.

`KahunaClient` implements `IDisposable`. `Dispose` closes the transport that the client created for
`Transport = Native`, with all its native connections. A transport that you give to the constructor stays
yours: the client does not dispose it, so dispose it yourself.

### 2.2 Which operations use the native protocol

| Operations | Native body |
|---|---|
| Single-key set and get | Binary layout |
| Single-key set and get with a key above 65,535 UTF-8 bytes | Key/value envelope |
| Delete, extend, exists, set-many, delete-many, get-many, exists-many, script transaction, exclusive key lock, prefix and range locks, bucket and prefix reads, paged range reads, start, commit and rollback of a transaction session | Key/value envelope |
| Lock acquire, release, extend, info | Lock envelope |
| Sequence get, create, update, next value, range reservation, delete | Sequence envelope |
| Watch, streamed scans, admin, cluster, backup, routing metadata | gRPC |

`NativeCommunication` derives from `GrpcCommunication`. It gives each operation that it does not carry to
gRPC. The benchmark option `--transport native-protobuf` and the property `BinarySetAndGet = false` send
set and get as envelopes too, for comparison runs.

The compare-and-set methods (`TryCompareValueAndSetKeyValue`, `TryCompareRevisionAndSetKeyValue`) use the
key/value envelope. The binary set layout has the compare sections, but the .NET client sends only the plain
set in it.

### 2.3 Discovery and fallback to gRPC

A node with no native endpoint gets all requests through gRPC. A cluster with a mix of nodes works.

The client asks a node for its native endpoint again in these cases:

| Event | New check |
|---|---|
| The node has no native endpoint. | In the background, 60 seconds after the last answer. Requests use gRPC in the meantime. |
| The membership call failed. | In the background, after 5 seconds. The client keeps the endpoint that it had, or uses gRPC when it had none. |
| Three connects to the endpoint failed in a row. | In the background, at the next request. The endpoint serves requests until the check completes. |
| The node sent `GoAway` with the reason `Shutdown` or `Leave`. | At once. The next request waits for the check, because the old address can now belong to another node. All callers share one check. The client also puts the node in the routing cooldown. |

`GoAway` with the reason `Idle` only closes the connection. The next request opens a new connection to the
same endpoint, with no check.

When a check gives a new address, the client retires the old endpoint. A retired endpoint opens no new
connection, and its connections close after their requests in flight. When a check fails after a `GoAway`,
the node goes back to the background checks, so its requests do not wait on each failed check.

`NativeCommunication.GetNodeReports()` gives, for each node, the native endpoint in use, the requests sent
on native connections and the requests that went through gRPC because the node had no native endpoint. Set
`NativeCommunication.RequireNativeEndpoint = true` to refuse such a request with `RpcException` and
`StatusCode.Unavailable` instead of sending it through gRPC. Use it for a run that must measure the native
protocol only.

### 2.4 Failures, retries and cancellation

- A transport failure gives `RpcException` with `StatusCode.Unavailable`, as on gRPC. The client also
  marks the endpoint as failed, as the gRPC transport does.
- The envelope operations keep the retry loops of `GrpcCommunication`. The native transport replaces only
  the send of one request.
- Binary set and get have their own loops in `NativeCommunication`, with the same rules as gRPC. Outside a
  transaction, they send the request again after `MustRetry` and `WaitingForReplication`, at most 5 times
  in all. A get goes one more time after a transport failure, as on gRPC, and it asks for the endpoint of
  the node again first. A set is not sent again after a transport failure.
- A request that the node refused with `Refused` did not run. The client sends it again on another
  connection, at most 3 times in all.
- A request above the frame limit of the node gives `RpcException` with `StatusCode.ResourceExhausted`. The
  client does not send it. The client compares the exact encoded size with the limit before it puts the
  request in the send buffer.
- An `Error` frame for a request gives `RpcException` with `StatusCode.Internal`.
- The client checks the cancellation token and the deadline under the connection lock, immediately before it
  puts the frame in the send buffer. A request whose token is cancelled before this point is not sent. A
  caller that waits for an admission and cancels leaves the queue at once.
- After the frame is in the send buffer, a cancelled token ends only the wait of the caller. It does not
  withdraw the request. The slot of that request stays out of the pool until its answer arrives, so a late
  answer cannot reach another request.
- A request without a cancellation token has one deadline of `DefaultOperationTimeout` (30 seconds by
  default). The deadline starts when the call starts. It covers the discovery of the node, the connect, the
  wait for an admission, the wait for room in the send buffer, the answer and the `MustRetry` loops. At the
  deadline, the call gives `TaskCanceledException`.
- A write that gets no answer has an unknown result on both transports.
- After a connection failure, the client opens a new connection. The wait between failed connects starts at
  50 ms and doubles up to 5 s, with ±20 % jitter.
- The client sends `Ping` after `NativeKeepAliveInterval` with no whole frame from the node. The `Pong` with
  the token of that `Ping`, or any other whole frame, answers it. Part of a frame does not. A `Pong` with a
  token that the client did not send fails the connection. The node stops reading at its in-flight bound, but it still sends its
  answers, so a busy connection stays alive without a `Pong`.

---

## 3. Wire reference

All integers are little-endian. A string is `u16 length` and then UTF-8 bytes. A byte array is
`u32 length` and then the bytes.

### 3.1 Connection start

1. The client sends an 8-byte preface: `u32 magic = 0x414E484B`, `u8 version = 1`, 3 bytes of zero.
2. The node answers with its own preface. Its version byte is the version that the node accepts.
3. When the versions are equal, the node sends one `Settings` frame. When they are not equal, the node
   closes the connection after its preface.
4. A client sends requests after it reads the `Settings` frame.

The node closes a connection that sends no preface in 10 seconds.

### 3.2 Frame

```
u32 length      bytes after this field: 6 + body length
u8  opcode
u8  flags
u32 requestId
... optional header sections, in flag order
... body
```

| Direction | Flag bit | Value | Meaning |
|---|---|---|---|
| Request | 0 | `0x01` | Reserved for a deadline section. A node of version 1 refuses it. |
| Answer | 0 | `0x01` | A route hint section follows the header (section 3.6). |
| Answer | 1 | `0x02` | Reserved for streamed answers. A client of version 1 refuses it. |

Rules:

- Request id 0 is for the frames of the connection (`Settings`, `Ping`, `Pong`, `GoAway`, and an `Error` of
  the connection). An operation with request id 0 is a fault of the connection.
- A frame of the connection has request id 0 and flags 0. The client fails the connection when a `Settings`,
  `Ping`, `Pong` or `GoAway` frame has another request id or other flags.
- A client does not use a request id again until its answer arrives or the connection closes.
- The node answers each request one time. The order of answers is not the order of requests.
- An answer has the opcode and the request id of its request.
- The node answers a request whose handler fails with `MustRetry` (set and get) or with the `MustRetry`
  answer of the envelope.

### 3.3 Opcodes

| Opcode | Name | Body |
|---|---|---|
| `0x01` | Set | Request `NativeSetRequest`; answer `NativeReply` |
| `0x02` | Get | Request `NativeGetRequest`; answer `NativeReply` |
| `0x03` | Key/value envelope | Protobuf `GrpcBatchClientKeyValueRequest`; answer `GrpcBatchClientKeyValueResponse` |
| `0x04` | Lock envelope | Protobuf `GrpcBatchClientLockRequest`; answer `GrpcBatchClientLockResponse` |
| `0x05` | Sequence envelope | Protobuf `GrpcBatchClientSequenceRequest`; answer `GrpcBatchClientSequenceResponse` |
| `0x70` | Settings | `u32 maxFrameLength`, `u32 maxRequestsInFlight`, `u64 features` (no feature bit in version 1) |
| `0x71` | Ping | `u64 token` |
| `0x72` | Pong | The `u64 token` of the `Ping`, with no change |
| `0x73` | GoAway | `u8 reason`: 1 shutdown, 2 leave, 3 idle |
| `0x74` | Error | `u16 code`, string message (at most 1,024 chars) |

The node answers a `Ping` from the client. The client answers a `Ping` from the node. A `Ping` does not count
as activity for the idle limit of the node. A client fails the connection when a `Pong` carries a token of 0
or a token that the client did not send.

The `Pong` frames that the client queues between two socket writes have an allowance of 4 KiB. A node that
sends `Ping` frames faster than the client can write the `Pong` frames fails the connection.

The .NET types `NativeSetRequest`, `NativeGetRequest` and `NativeReply` are in
`Kahuna.Shared/Communication/Native/NativeMessages.cs`. The protobuf messages of the envelopes are in
`Kahuna.Shared/Communication/Grpc/Protos/keyvalues.proto`, `locks.proto` and `sequences.proto`.

### 3.4 Errors

| Code | Name | Request id | Connection |
|---|---|---|---|
| 1 | UnsupportedVersion | 0 | Reserved. The node closes after its preface instead. |
| 2 | UnknownOpcode | The request | Stays open |
| 3 | MalformedBody | The request | Stays open |
| 4 | FrameTooLarge | 0 | Closes |
| 5 | UnsupportedField | The request | Stays open |
| 6 | TooManyRequestsInFlight | — | Reserved. The node stops reading at its bound instead. |
| 7 | NotAuthorized | The request | Stays open |
| 8 | UnknownFlag | The request | Stays open |
| 9 | MalformedFrame | 0 | Closes |
| 10 | Refused | The request | Stays open. The node sent `GoAway` and did not run the request. |

Code 0 is reserved. No error has it. A client treats an `Error` frame with code 0 as a malformed frame and
fails the connection.

A length field below 6 gives `MalformedFrame`. The node checks the length field when its 4 bytes arrive, so
it does not wait for the rest of the header. A length field above `maxFrameLength` gives `FrameTooLarge`.
The node reads no body in both cases. An operation with request id 0 gives `MalformedFrame`.

A string must be valid UTF-8. A request with a string that is not valid UTF-8 gives `MalformedBody`, and the
node does not run it. The replacement character U+FFFD is valid when it has its correct UTF-8 encoding
(`EF BF BD`).

The input limits (`--max-key-bytes`, `--max-value-bytes`, `--max-batch-items`) give the response type that
the gRPC service gives for the same request, for example `InvalidInput`. They do not give an `Error` frame.

The maximum frame length of a node fits the largest message that its gRPC services accept, and a binary set
with a key and two values at their input limits.

### 3.5 Binary messages

A binary message has a fixed-width part, a presence byte and optional sections in the order of the presence
bits. A receiver refuses a message with a presence bit that it does not know (`UnsupportedField`), because a
dropped compare condition or transaction id changes the result of a write. A new optional field gets a new
presence bit or a new opcode. It does not change the fixed part.

An HLC timestamp is `i32 node`, `i64 physical`, `u32 counter`.

The fields with a fixed set of values use these numbers:

| Field | Values |
|---|---|
| `durability` | 0 `Ephemeral`, 1 `Persistent` |
| `conflictPolicy` | 0 `Normal`, 1 `Yield` |
| `flags` (`KeyValueFlags`) | `0x001` Set, `0x002` SetNoRevision, `0x004` SetIfExists, `0x008` SetIfNotExists, `0x010` SetIfEqualToValue, `0x020` SetIfEqualToRevision, `0x040` FenceRetry, `0x080` ReplicationRetry, `0x100` AbortWhenDoomed, `0x200` YieldToOlderReaders |
| `readMode` | 0 `Default`, 1 `StatementSnapshot` |
| `type` (`KeyValueResponseType`) | 0 Set, 1 NotSet, 3 Get, 11 WaitingForReplication, 99 Errored, 100 InvalidInput, 101 MustRetry, 102 Aborted, 103 DoesNotExist, 108 AdmissionRefused, 114 NotApplied, 115 StorageCorrupt, 116 SnapshotTooOld. The full list is in `Kahuna.Shared/KeyValue/KeyValueResponseType.cs`. |
| `provenance` (`KahunaRouteProvenance`) | 0 `Unknown`, 1 `Executed`, 2 `Forwarded` |

**`NativeSetRequest`** (opcode `0x01`)

```
u8  presence        bit 0 Value, bit 1 CompareValue, bit 2 Transaction, bit 3 Coordinator
u8  durability
u8  conflictPolicy
u8  reserved (0)
u32 flags           KeyValueFlags
i32 expiresMs
i64 compareRevision
string key
[Value]        byte array
[CompareValue] byte array
[Transaction]  HLC timestamp
[Coordinator]  string coordinatorKey, u64 operationIdHigh, u64 operationIdLow
```

A set with no `Value` section carries a null value, as a protobuf set without its `value` field does. A
`Value` section with length 0 carries an empty value.

**`NativeGetRequest`** (opcode `0x02`)

```
u8  presence        bit 2 Transaction, bit 3 Coordinator, bit 4 ReadTimestamp, bit 5 IntentWaitHoldsLocks
u8  durability
u8  readMode
u8  reserved (0)
i64 revision
i32 intentWaitMs
string key
[Transaction]   HLC timestamp
[ReadTimestamp] HLC timestamp
[Coordinator]   string coordinatorKey, u64 operationIdHigh, u64 operationIdLow
```

**`NativeReply`** (answer to `0x01` and `0x02`)

```
u8  type            KeyValueResponseType
u8  presence        bit 0 Value, bit 1 RecordAnchorKey
i64 revision
HLC timestamp lastModified
i32 timeElapsedMs
[Value]           byte array
[RecordAnchorKey] string
```

The binary messages do not carry these fields of the protobuf messages:

- Set request: `RoutedGeneration`. Only the paths between nodes send it.
- Get answer: `ServedFrom`, `Expires`, `LastUsed`, `State`, `OwnStagedWrite`, `AbsentRevision`. The .NET
  client does not return them from a single-key get.
- Set answer: `ServedFrom`.

A test compares the binary messages with the protobuf descriptors. It fails when a protobuf message gets a
field that the binary message does not map and does not list as not carried.

### 3.6 Route hint section

When answer flag bit 0 is set, this section comes before the body:

```
i32 partitionId
u8  provenance      KahunaRouteProvenance
i64 generation
[Forwarded] string endpoint
```

When the provenance is `Executed`, the node that answers owns the partition, and the section has no
endpoint. When the provenance is `Forwarded`, the endpoint is the advertised client URL of the owner, the
same value that a gRPC hint carries. The client keeps its routes by the client URL of each node and finds
the native endpoint of that node through discovery. `--disable-routing-hints` turns the section off.

### 3.7 Example

A get of the key `user/1` from persistent storage, with request id 1 and no optional section:

```
1E 00 00 00   length 30 = 6 + 24
02            opcode Get
00            flags
01 00 00 00   requestId 1
00            presence: no section
01            durability Persistent
00            readMode Default
00            reserved
FF FF FF FF FF FF FF FF   revision -1 (the current revision)
00 00 00 00   intentWaitMs 0
06 00         key length 6
75 73 65 72 2F 31         "user/1"
```

The answer, with a route hint for partition 7 and the value `hi`:

```
37 00 00 00   length 55 = 6 + 13 + 36
02            opcode Get
01            flags: route hint section
01 00 00 00   requestId 1
07 00 00 00   partitionId 7
01            provenance Executed (no endpoint)
03 00 00 00 00 00 00 00   generation 3
03            type Get
01            presence: Value
05 00 00 00 00 00 00 00   revision 5
01 00 00 00 10 00 00 00 00 00 00 00 00 00 00 00   lastModified: node 1, physical 16, counter 0
00 00 00 00   timeElapsedMs 0
02 00 00 00   value length 2
68 69         "hi"
```

A test encodes these two frames and compares them with these bytes.

### 3.8 Flow control and flush policy

- The node runs at most `maxRequestsInFlight` requests for one connection. At this bound the read loop
  stops, and TCP holds the next request back. A client that does not read stops the read loop of the node
  in the same way, because the node waits for the flush of its answers.
- The client keeps its requests in flight at or below the smaller of its own bound and the bound of the
  node.
- The node waits for a free admission before it reads the body of a frame above 256 KiB. A saturated
  connection does not hold an extra large body in memory.
- The client sender and the node writer make one socket write for each burst of frames. Each one yields one
  time to the thread pool before it takes the frames that wait, so callers and handlers that are already
  scheduled add their frames to the same write. This policy decides the throughput. A change to it needs a
  new measurement at concurrency 1, 8 and 64.

---

## 4. Measured results

Setup: one standalone node and `Kahuna.Benchmark` on the same 8-core Apple M3 MacBook Air (4 performance
cores, 4 efficiency cores, no fan), loopback, RocksDB, 2 connections, concurrency 64, 10,000 keys, 15 s
after a 3 s warm-up. The node and the client share the 8 cores, so throughput follows the CPU cost of one
operation. `native` is the binary layout for set and get. `native-protobuf` sends them as envelopes. The
CPU figures are the CPU time of the node process and the client process, divided by the requests.

The machine has no fan. After some minutes of full load it slows down, and the two transports do not slow down
by the same amount: in the rounds without a pause, the reads were 6 % lower for native and 4 % lower for gRPC.
For the reads and the ephemeral writes of the first table, each run had a pause of 60 s before it, a new node
and a discarded run of 5 s. The persistent writes use about 2 cores, so they ran without the pause, with a new
node for each run or each pair of runs.

In the other tables of this section, the node set a thread pool minimum of 256 worker threads, the fixed value
before the `--thread-pool-min-threads` option. With the runtime minimum, which is now the default, the node kept
20 to 28 pool threads instead of 57 to 101, and both transports were faster. Same method, with a pause before
each run:

| Workload | Minimum 256 | Runtime minimum | Change |
|---|---|---|---|
| Native reads, req/s (3 pairs) | mean 451,577 | mean 493,709 | +9.3 % |
| gRPC reads, req/s (3 pairs) | mean 378,782 | mean 438,065 | +15.7 % |
| Native ephemeral writes, req/s (2 pairs) | 312,256 / 317,511 | 356,451 / 357,413 | +13.4 % |
| Reads, p99, native / gRPC | 0.32 to 0.35 / 0.35 to 0.41 ms | 0.27 to 0.29 / 0.27 to 0.30 ms | |

gRPC gains more than native, so with the runtime minimum the native reads are 12.7 % above the gRPC reads.

| Workload | gRPC | native | native vs gRPC |
|---|---|---|---|
| Reads, req/s (3 runs each) | 391,000 to 397,000 | 453,000 to 462,000 | +15.9 % to +16.9 % for each round, +16.5 % on the mean |
| Reads, p99 | 0.34 to 0.37 ms | 0.32 to 0.36 ms | |
| Reads, CPU for each read | 22.3 to 22.7 µs | 18.0 to 19.1 µs | |
| Ephemeral writes, req/s (3 runs each) | 297,000 | 309,000 to 316,000 | +3.9 % to +6.4 % for each pair, +5.5 % on the mean |
| Ephemeral writes, p99 | 0.44 ms | 0.38 to 0.44 ms | |
| Ephemeral writes, CPU for each write | 27.0 to 29.4 µs | 23.6 to 27.3 µs | |
| Persistent writes, req/s (4 runs each) | 7,561 to 8,305 (mean 7,852) | 7,502 to 8,170 (mean 7,799) | -0.7 % on the mean, the ranges overlap |
| Persistent writes, p50 | 7.8 to 8.1 ms | 7.8 to 8.2 ms | |
| Persistent writes, p99 | 13.3 to 27.3 ms | 13.2 to 15.5 ms | |
| Persistent writes, CPU for each write | 261 to 304 µs | 255 to 286 µs | |

Interleaved rounds without a pause, one node for all the reads and a new node before each write run:

| Workload | gRPC | native-protobuf | native |
|---|---|---|---|
| Reads, req/s (5 rounds) | 373,000 to 382,000 | 354,000 to 390,000 | 409,000 to 432,000 |
| Reads, gain over gRPC in the same round | — | -6.0 % to +4.6 % | +9.3 % to +13.2 % |
| Ephemeral writes, req/s (3 rounds) | 278,000 to 288,000 | 281,000 to 286,000 | 300,000 to 304,000 |
| Ephemeral writes, gain over gRPC in the same round | — | -0.5 % to +2.4 % | +5.5 % to +8.9 % |

Other read runs on the same setup, one run each without a pause:

| Workload | gRPC | native |
|---|---|---|
| Concurrency 1 | 14,582 req/s | 19,213 req/s (+32 %) |
| Concurrency 8 | 105,293 req/s | 134,410 req/s (+28 %) |
| 1 connection | 347,480 req/s | 441,817 req/s (+27 %) |
| 2 connections | 361,622 req/s | 421,176 req/s (+16 %) |
| 4 connections | 373,779 req/s | 386,113 req/s (+3 %) |
| 8 connections | 368,495 req/s | 362,599 req/s (-2 %) |
| TLS on both transports, 3 rounds | 330,000 to 361,000 req/s | 367,000 to 381,000 req/s (+5.6 % to +11.4 %) |

Notes:

- The read rows of the first table come from a later set than the other rows. Between the two sets, the
  answers of the node handlers moved from a channel, which takes a lock for each answer, to a queue without a
  lock. In 6 of 6 pairs of runs, the reads gained 1.3 % to 4.8 %. The ephemeral writes did not change outside
  the noise (+0.7 %, the ranges overlap), and the reads at concurrency 1 and 8 did not change.
- The native handlers call the same internal method for each operation as the gRPC service: the input
  checks, the admission control and the route hints. The prototype called the store directly and measured
  +26 % to +34 % on reads. The shared path costs part of that gain.
- On this machine the native transport has its highest read throughput with 1 connection, and gRPC with 4.
  In the one round of this comparison that the slowdown did not affect, native with 1 connection was 15.4 %
  above gRPC with 4 connections.
- Persistent writes wait on the disk sync. The two transports have the same p50, and the native transport
  uses less CPU for each write. One gRPC run had a p99 of 27 ms.
- These are loopback runs on one machine. A real network and a cluster are not measured here.
