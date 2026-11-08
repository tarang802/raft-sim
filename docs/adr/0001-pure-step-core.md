# 1. The Raft core is a pure Step function

Status: accepted

## Context

Consensus bugs show up only under rare interleavings. To replay one exactly, every source of nondeterminism has to live outside the code under test.

## Decision

`raft.Node` has a single entry point, `Step(Event) Output`. It starts no goroutines, reads no clock, draws no random numbers and does no I/O. Events are an incoming message, the two ticks (election timeout and heartbeat), a client proposal, and a restart that carries the state recovered from disk. The Output lists disk operations, messages, newly committed entries, the commit index, an optional proposal result and timer requests.

Timers are requested, not run. The node asks for an election timer as a range (`TimerRange{Min, Max}`), and the host draws the actual delay from its seeded generator; a new request cancels the old one. Heartbeats are a fixed interval the host schedules whenever `Output.Heartbeat` is set. A per-millisecond tick would have cost thousands of no-op steps per simulated second.

## Consequences

The simulator owns time and randomness, so one seed fixes a whole run, and the core is easy to drive by hand in tests. The cost is that the host must honour the output ordering (ADR 2).
