# raft-sim

A deterministic simulator for the Raft consensus algorithm. It runs a whole cluster on a virtual clock over a network that loses, duplicates, reorders and partitions messages, crashes and restarts nodes at random, and checks Raft's safety properties the whole time. Every run is reproducible from its seed.

No dependencies beyond the Python 3.10+ standard library.

```bash
pip install -e ".[dev]"
raft-sim run --seed 1 --chaos --drop 0.05
raft-sim fuzz --chaos --drop 0.1 --dup 0.05 --seeds 1000
```

## What it implements

Section 5 of the [Raft paper](https://raft.github.io/raft.pdf):

- Leader election with randomized timeouts and the "log is at least as up to date" vote restriction
- Log replication with consistency checks, conflict truncation, and a hint that skips a whole conflicting term per round trip
- Commitment by majority, restricted to entries from the leader's current term; new leaders append a no-op so earlier entries can commit
- Persistent state (`current_term`, `voted_for`, `log`) that survives crashes, and volatile state that doesn't

Not implemented: snapshots/log compaction, membership changes, and client sessions (exactly-once semantics).

## What it checks

`InvariantChecker` checks these as events happen and raises `InvariantViolation` at the first breach:

| Invariant | Checked |
|---|---|
| Election safety: at most one leader per term | whenever a leader is elected |
| Leader completeness: a new leader holds every committed entry | whenever a leader is elected |
| Commit safety: an index is never committed with two different entries | on every commit |
| State machine safety: no two nodes apply different entries at the same index | on every apply |
| Log matching: same index and term means identical prefixes | every 10 virtual ms, across all node pairs |

The test suite plants three classic bugs and confirms the checker catches each one: votes that ignore log freshness, voting twice in one term, and the commit-by-count bug from Figure 8 of the paper. Figure 8 is replayed as a scripted scenario because random chaos almost never produces it.

## Library use

```python
from raft_sim import Simulator, Config, Chaos, Workload

sim = Simulator(Config(nodes=5, drop_rate=0.05), seed=7)
Workload(until=4000).install(sim)   # a client submitting commands to the leader
Chaos(until=3000).install(sim)      # random crashes, restarts and partitions, then full repair
sim.run(4000)

print(sim.leader().id, sim.nodes[0].applied)
for event in sim.events:
    print(event)
```

You can also script faults by hand: `sim.crash(i)`, `sim.restart(i)`, `sim.partition([0, 1], [2, 3, 4])`, `sim.heal()`, `sim.submit(cmd, via=i)`.

## Layout

```
raft_sim/node.py        the Raft node
raft_sim/sim.py         event loop, network, fault controls
raft_sim/invariants.py  safety checks
raft_sim/chaos.py       random fault schedule and client workload
raft_sim/cli.py         `raft-sim run` and `raft-sim fuzz`
tests/test_raft.py      behaviour, 150 chaos seeds, planted-bug tests
```
