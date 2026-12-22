# Client retries guide

The .NET client repeats an operation when a node is down or when the nodes elect a leader. An
application does not need its own retry loop for these cases. This guide tells which operations the
client repeats, for how long, and which failures still reach the caller.

---

## 1. When the client repeats an operation

| What happened | What the client does |
| --- | --- |
| A node does not answer | It sends the operation to the next endpoint at once. When no endpoint answers, it keeps trying for 5 seconds. |
| A node answers `MustRetry` or `WaitingForReplication` | It sends the operation again with a growing delay, until `RetryTimeout` ends. |
| A node answers any other error | It gives the error to the caller. |

Give the client every node as an endpoint. With one endpoint, the client can only wait for that node.

An endpoint that failed is avoided for `RoutingEndpointCooldown` while another endpoint is available.

---

## 2. Requests with an unknown result

A connection can break after a request left. The client then does not know whether the node ran the
request. It repeats the request only when a second run is safe:

| Operation | Repeated when the result is unknown | Reason |
| --- | --- | --- |
| Get, exists, scans | Yes | A read changes nothing. A scan is not repeated after it returned an item. |
| Lock acquire, extend, unlock | Yes | The call carries the token of its owner. The same owner gets the same grant and fencing token. |
| Sequence allocation | Yes | No value is returned twice. Without an idempotency key, values can be skipped. |
| Start of a transaction | Yes | A session that nobody uses expires. |
| Commit, rollback | With a record anchor | The anchor names the durable decision, so the second call reads that decision. |
| Set, compare and set, delete, extend | No | A second run could overwrite a newer value. |
| Scripts, many-key writes, sequence create, update and delete | No | A second run could apply the change twice. |

Every operation is repeated when the client knows that the request was not sent, for example when the
node refused the connection.

After a connection error from a write, read the key before you write again, or write with a compare on
the revision.

A node also answers `MustRetry` when it forwarded a request to the leader and got no answer. The write can
have run in that case. The client repeats it, because the server asks every caller to resolve that answer
with a retry. A compare and set that ran the first time then reports that it did not set the value. The
update of a sequence is not repeated after `MustRetry`, because a second run could return the sequence to
values that it already issued.

Many-key writes return one result for each item. The client sends again only the items that a node
refused.

---

## 3. Transactions

Inside a session, the client repeats only a request that was not sent. `RetryableTransaction` repeats the
whole transaction instead:

* after a conflict with another transaction, up to 10 times;
* after `MustRetry`, until `RetryTimeout` ends;
* after a node stopped, when the commit was not sent yet.

The callback can run more than once, so keep other side effects out of it. When a commit has no known
decision and its rollback is not confirmed, `RetryableTransaction` does not run the callback again. The
error reaches the caller.

---

## 4. Settings

| Option | Default | Meaning |
| --- | --- | --- |
| `RetryTimeout` | 30 s | How long an operation is repeated. Zero turns the waits off: an operation makes at most one attempt on each endpoint. |
| `RoutingEndpointCooldown` | 5 s | How long a failed endpoint is avoided. |
| `DefaultOperationTimeout` | 30 s | The limit of one gRPC attempt when the caller gives no token. |

The `CancellationToken` of a call ends its repeats at any time. Lock calls also wait for an election
inside the transport, and `RetryTimeout` does not change that wait.

The rate limiters do not wait for an election. They have their own `MaxRetries` and `FailureMode`, so a
refusal reaches them at once. A decision that was not sent still goes to another endpoint.

The calls that administer the cluster, its ranges and its backups are not repeated. A watch opens and
resumes with its own loop. See the [watch streams guide](keyvalue-watch-streams-guide.md).
