# 2. Persist before send, in output order

Status: accepted

## Context

Figure 2 requires persistent state to be on stable storage before a node responds to RPCs. The spec makes the simulator, not the core, responsible for enforcing this, and a crash must lose any write that was not synced.

## Decision

Each Output's disk operations are queued on the node's virtual disk as one batch, which becomes durable after a random fsync delay. The Output's messages, applied entries and client replies are released only when that batch, and every batch queued before it, is durable. Outputs therefore complete strictly in the order they were produced. That holds even for an output with nothing to persist, and for one that completes at the same virtual instant as an earlier one; the fuzzer found a bug in exactly that case.

A crash discards the pending batches and everything waiting on them.

The checker registers commits and applies when the output carrying them completes, not when the core decides on them. A one-node cluster decides to commit before its own write is durable; if it crashes in that window nobody ever saw the commit, so it must not count as one.

## Consequences

Mutation 2 (replying before persisting the vote) can be expressed entirely in the core: the vote's write is held back until the node's next step, so the reply leaves without waiting for it. The simulator's ordering is unchanged, and the harness catches the resulting double vote.
