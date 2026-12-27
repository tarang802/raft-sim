# raft-sim

Raft consensus written as a pure state machine, plus the machinery that proves it correct:

- a deterministic simulator with a virtual clock, a faulty virtual network and virtual disks
- a replicated key-value store with client sessions
- clients that record everything they do
- a linearizability checker
- five Raft bugs that can be switched back on, which the harness must catch

Go 1.22+, standard library only. (One test-only module, [`crosscheck`](crosscheck), uses Porcupine.)

Consensus code tends to look right and then fail only under a rare interleaving of crashes, partitions and delays. Here, any failure replays exactly from its seed, and the mutation suite proves the tests would notice a real bug.

```bash
go test ./...                                    # everything, 2,000 seeds per fuzz test (a few minutes)
go test -short ./...                             # the same with 200 seeds
go run ./cmd/raft-sim demo                       # the stale-leader walkthrough
go run ./cmd/raft-sim run -seed 7                # one seed: trace, stats, linearizability
go run ./cmd/raft-sim fuzz -seeds 10000          # many seeds; prints any that fail
go run ./cmd/raft-sim hunt -bug no-truncate      # seeds until a seeded bug is caught
go run ./cmd/raft-sim run -seed 96 -scenario figure8 -bug commit-prior-term   # replay a catch
```

## Example

Five nodes elect a leader. The leader is cut off from the other four and keeps accepting writes it can never commit. The majority elects a new leader and commits other writes. The old leader rejoins and must discard its uncommitted entries. Then the checker confirms that every client saw a linearizable history:

```
$ go run ./cmd/raft-sim demo
...
n4 (term 1) was isolated and appended 14 entries it could not commit; n2 took over;
after healing, 0 of them survive anywhere; history linearizable (376 ops, 396 steps, 2ms)
```

Switch a bug back on and the harness fails on a specific seed. Replaying that seed reproduces the failure exactly, down to the trace hash:

```
$ go run ./cmd/raft-sim run -seed 96 -scenario figure8 -bug commit-prior-term
...
  2248.156ms leader    n1 t12
  2248.156ms VIOLATION leader completeness violated at 2248.156ms: n1 leads term 12 but
             its log (len 49) lacks the prefix (len 30) committed before it
seed 96, scenario figure8, bugs commit-prior-term: 2248ms simulated, 1143 steps, trace hash f87edc0e7d3ac1bd
```

## Architecture

```
+------------------------ deterministic simulator (one seed) -------------------------+
| virtual clock | virtual network: latency, drop, duplicate, reorder, partition        |
| virtual disk per node: writes not yet synced are lost when the node crashes          |
| node 1..n: raft.Node (pure Step) + kv.Store state machine                            |
| clients (put / get / cas) --> history --> lincheck (per key, memoized)               |
| nemesis: partitions, leader isolation, crashes, restarts, pauses, all from the seed  |
| checker: five Raft invariants after every simulated step                             |
+--------------------------------------------------------------------------------------+
```

| Package | What it is |
|---|---|
| [`raft`](raft) | The core. `Step(Event) Output` with no goroutines, clock, randomness or I/O. Events: message, election timeout, heartbeat, proposal, compaction, restart. Output: disk writes, messages, entries to apply, commit index, timer requests. |
| [`kv`](kv) | Put, get and compare-and-set, with per-client sessions so a retried command applies once. |
| [`lincheck`](lincheck) | Generic Wing & Gong / Lowe linearizability search with memoization and a step budget. |
| [`sim`](sim) | Event queue ordered by (virtual time, sequence number), network, disks, pauses, clients, nemesis, invariant checker, scenarios, mutation suite. |
| [`crosscheck`](crosscheck) | Separate module comparing `lincheck` with [Porcupine](https://github.com/anishathalye/porcupine). Run it with `cd crosscheck && go test`. |
| [`cmd/raft-sim`](cmd/raft-sim) | CLI: `run`, `fuzz`, `hunt`, `demo`, `experiments`. |

The simulator enforces **persist before send**. An output's messages, applied entries and client replies wait until its disk writes, and every write queued before them, are durable. A crash throws away pending writes along with everything waiting on them.

## What is checked

After every simulated step:

| Invariant | How |
|---|---|
| At most one leader per term | term-to-leader map |
| A leader never overwrites or deletes its own entries | disk operations issued while leading |
| Log matching | hash chains over mirrored logs, checked incrementally when a log changes |
| Leader completeness | a new leader of term T holds everything committed in terms below T |
| State machine safety | every node applies the same entry at each index, and snapshots taken at the same index are identical |

After every run, the client history is split by key and checked for linearizability. Operations that timed out count as possibly taking effect at any point after their call.

## Guarantees, one test each

| Guarantee | Test |
|---|---|
| The same seed produces an identical trace | `TestSameSeedSameTrace` |
| Every invariant holds over thousands of seeds | `TestFuzzCorrectCore` (2,000 seeds by default; 10,000 verified with `-args -seeds=10000`) |
| Histories are linearizable over those seeds | `TestFuzzCorrectCore` |
| Each seeded bug is detected | `TestMutationsAreCaught`, `TestMutationRegressions` |
| Snapshots preserve all of the above | `TestFuzzWithSnapshots` (2,000 seeds, compacting every 5 entries), `TestLaggingNodeCatchesUpBySnapshot` |
| The linearizability checker agrees with Porcupine | `crosscheck.TestAgreesWithPorcupine` (900 histories, intact and corrupted) |
| Retried client commands apply once | `TestRetriedCommandsApplyOnce`, `kv.TestRetriedCommandAppliesOnce` |

## Seeded bugs

| Bug (`-bug`) | What it breaks | Caught within | Committed seed | Caught as |
|---|---|---|---|---|
| `commit-prior-term` | commits earlier-term entries by counting replicas (Figure 8) | 500 seeds, `figure8` scenario | 96 | leader completeness |
| `late-vote-persist` | replies to a candidate before persisting the vote | 500 seeds, `split-vote` scenario | 60 | election safety |
| `skip-up-to-date-check` | votes without the "candidate's log is at least as up to date" check | 50 seeds, default | 1 | leader completeness |
| `no-truncate` | keeps conflicting follower entries | 50 seeds, default | 2 | log matching |
| `snapshot-keeps-suffix` | keeps a conflicting log after installing a snapshot | 50 seeds, `snapshot` scenario | 13 | log matching |

Each catching seed is committed in [`sim/testdata/mutations`](sim/testdata/mutations) with the trace leading up to the violation, and a regression test replays it. The targeted scenarios are fuzzed against the correct core too, so a catch is never a false alarm.

## Experiments

[EXPERIMENTS.md](EXPERIMENTS.md) covers:

- election convergence against timeout range
- unavailability after a leader failure
- messages per committed entry
- commit latency against drop and duplicate rates
- checker time against history length
- seeds needed to detect each mutation

Regenerate it with `go run ./cmd/raft-sim experiments`.

## Decisions

Every ambiguous decision is recorded in [docs/adr](docs/adr): the pure Step interface, persist-before-send ordering, mutations as configuration, the leader no-op, client semantics, the linearizability checker, how invariants are checked incrementally, the targeted mutation scenarios, and snapshots.

## Scope

Implemented: leader election, log replication, persistence and snapshots (InstallSnapshot, sent whole rather than in chunks), from the [Raft paper](https://raft.github.io/raft.pdf). Snapshots are off by default; set `Config.SnapshotEvery` or use `-scenario snapshot`.

Not implemented: membership changes, real networking, pre-vote, read leases, batching beyond per-RPC entry limits, and throughput work.
