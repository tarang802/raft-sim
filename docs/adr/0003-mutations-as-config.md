# 3. Seeded bugs are switched by configuration, not build tags

Status: accepted

## Context

The spec asks for "a build flag" that reintroduces each classic bug. Build tags would mean one binary per bug, and the mutation tests could not exercise all four in one `go test` run.

## Decision

`raft.Config.Bugs` is a bitmask of `raft.Bug` values. Each bug is a one-line branch at the exact place the correct rule lives: `maybeCommit`, `handleVote`, `upToDate` and `handleApp`. The CLI exposes it as `-bug name`.

## Consequences

One test run proves all four bugs are caught, and any catching seed replays from the command line. The branches add a bit test each to the hot path, which doesn't matter here.
