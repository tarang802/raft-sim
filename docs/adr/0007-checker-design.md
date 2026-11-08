# 7. How the invariants are checked after every step

Status: accepted

## Decision

The checker mirrors each node's log from the disk operations the node issues, rewinding to the durable log on a crash. For each entry it keeps the term and a running hash chain, which makes every check incremental:

- **Election safety:** after every step, a map from each term to the node seen leading it.
- **Leader append-only:** a leader that issues a truncate, or an append that doesn't extend its log, fails.
- **Log matching:** when a node's log changes from index k, compare it with every other node at the highest index at or above k where their terms agree. Equal hash chains there mean equal prefixes.
- **Leader completeness:** a new leader of term T must hold the committed prefix up to the last index committed in a term below T. The first version compared against everything committed, and it fired falsely when a node that was paused mid-election woke up and won a stale term; the fuzzer found this. The commit term of an index is bounded by the lowest term of any node seen committing it.
- **State machine safety:** a global record of the entry applied at each index, and of the committed prefix.

## Consequences

All five invariants run after every simulated event at the cost of a few comparisons, which is what lets thousands of seeds run in seconds.
