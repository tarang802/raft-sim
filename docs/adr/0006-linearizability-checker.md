# 6. Linearizability checking

Status: accepted

## Decision

`lincheck` implements the Wing & Gong search with Lowe's memoization over (set of linearized operations, model state), the same algorithm Porcupine uses. Histories are split by key, because a key-value store is a set of independent registers (P-compositionality).

- An unknown operation gets a return time of +infinity, and the model accepts any output for it. An unknown put can be linearized at the very end, which is the same as never taking effect.
- When one operation returns at the same instant another is called, the two count as concurrent: calls sort before returns at equal times. This is the permissive choice. It can miss a violation that hinges on an exact tie, but it never reports a false one.
- Each search has a step budget. A key that exceeds it is reported as "gave up", never as a pass, and the fuzz test fails if any seed gives up.
- History length is bounded by the workload's `MaxOps`. Checker time against history length is in EXPERIMENTS.md.

The search is tested against brute-force enumeration on thousands of small random histories. It is also compared with Porcupine on simulated histories, both intact and with a read corrupted. That test lives in its own module, `crosscheck`, so the main module stays free of dependencies.
