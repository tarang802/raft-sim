# 8. Some mutations get a targeted fault profile

Status: accepted

## Context

The default scenario catches two of the four bugs within a few seeds, but catches neither commit-prior-term nor late-vote-persist in 5,000 seeds. Both depend on a narrow interleaving.

## Decision

Each mutation names the scenario it is hunted with and a seed limit (`sim.Mutations`):

- **Figure 8** uses single-entry batches, so an old-term entry can reach a majority before the new leader's no-op does, plus frequent leader isolation and crashes.
- **Late vote persist** uses three nodes, an election timeout only 15ms wide so candidates collide in the same term, and a crash or restart every few milliseconds.

Both scenarios are also fuzzed against the correct core, so a catch can't be a false alarm. Each catching seed is committed under `sim/testdata/mutations` with the tail of its trace, and a regression test replays it.
