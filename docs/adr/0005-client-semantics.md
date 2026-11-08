# 5. Client sessions, outcomes and reads through the log

Status: accepted

## Decision

- Each command carries `(client, seq)`. The state machine remembers each client's last sequence number and its result, so a retry gets the original result back instead of executing again. A command older than the client's latest is ignored.
- Every operation goes through the log, reads included. A stale leader in a minority can still accept a read, but it can never commit it, so it never answers. There is no read-index or lease optimisation (out of scope).
- A client sends to the node it believes is leader. On a timeout or a "not leader" reply it retries the same `(client, seq)`, following the leader hint when there is one.
- The outcome is `ok` with the state machine's result; `fail` when every attempt was explicitly rejected by a non-leader, so it cannot have taken effect; otherwise `unknown` once the operation's deadline passes. Operations still running when a run ends are also `unknown`.
- Client links have the same latency and drop rate as node links, but partitions don't cut clients off: the nemesis models server-side faults.

## Consequences

The checker drops `fail` operations and treats an `unknown` one as possibly taking effect at any point after its call, or never.
