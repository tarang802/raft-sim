# raft-sim experiments

200 seeds per data point unless stated. Times are virtual (simulated) milliseconds,
except checker time, which is wall-clock. Regenerate with `go run ./cmd/raft-sim experiments`.

## Election convergence against timeout range

Five nodes boot together on a clean network; time until the first leader. The timeout is drawn from [150ms, 150ms + width].

| width | mean | p50 | p99 | max | mean term reached |
|---|---|---|---|---|---|
| 5ms | 1098 | 777 | 4576 | 8235 | 7.15 |
| 15ms | 275 | 171 | 779 | 795 | 1.71 |
| 50ms | 189 | 171 | 508 | 691 | 1.11 |
| 150ms | 188 | 181 | 266 | 268 | 1.00 |
| 300ms | 219 | 207 | 346 | 347 | 1.00 |

## Unavailability after leader failure

A stable five-node cluster loses its leader to a crash; time until a new leader has committed an entry of its own term.

| timeout range | mean | p50 | p99 | max |
|---|---|---|---|---|
| 150-300ms | 220 | 209 | 492 | 608 |
| 300-600ms | 397 | 383 | 709 | 772 |
| 50-100ms | 106 | 94 | 287 | 350 |

## Messages per committed entry

Five nodes, no faults, 4s of closed-loop clients (50 seeds per row). Counts every RPC and response, heartbeats included.

| clients | committed | messages | per entry |
|---|---|---|---|
| 1 | 7621 | 104768 | 13.7 |
| 4 | 29431 | 421906 | 14.3 |
| 16 | 121946 | 3022283 | 24.8 |

## Commit latency against drop and duplicate rates

Client-observed latency (call to reply) of successful operations, five nodes, no crashes. Message latency is 1-10ms.

| drop | dup | ops ok | p50 | p90 | p99 |
|---|---|---|---|---|---|
| 0.00 | 0.00 | 4483 | 23.6 | 30.1 | 228.0 |
| 0.00 | 0.10 | 4515 | 20.0 | 26.5 | 226.9 |
| 0.05 | 0.00 | 4497 | 26.8 | 135.8 | 296.1 |
| 0.05 | 0.10 | 4503 | 23.9 | 132.2 | 289.3 |
| 0.10 | 0.00 | 4506 | 29.6 | 150.5 | 455.9 |
| 0.10 | 0.10 | 4511 | 27.3 | 148.0 | 436.0 |
| 0.20 | 0.00 | 3420 | 49.3 | 368.4 | 790.8 |
| 0.20 | 0.10 | 3521 | 43.8 | 357.2 | 799.5 |

## Checker time against history length

Default fault scenario, three keys, 20 seeds per row. Wall-clock time for the per-key search.

| ops | mean time | max time | mean steps | max steps |
|---|---|---|---|---|
| 50 | 0.15ms | 1.00ms | 104 | 268 |
| 100 | 0.16ms | 1.48ms | 199 | 354 |
| 200 | 0.14ms | 1.10ms | 444 | 1032 |
| 400 | 7.92ms | 144.54ms | 966 | 1615 |
| 800 | 12.13ms | 158.22ms | 2046 | 3245 |

## Seeds needed to detect each mutation

Each bug is hunted from five starting seeds (0, 10000, 20000, 30000, 40000) with the scenario the mutation suite uses.

| bug | scenario | stated limit | seeds to detect (5 hunts) | mean | first failure |
|---|---|---|---|---|---|
| commit-prior-term | figure8 | 500 | [97 3 20 59 124] | 60.6 | leader completeness |
| late-vote-persist | split-vote | 500 | [61 119 98 171 95] | 108.8 | election safety |
| skip-up-to-date-check | default | 50 | [2 6 1 1 3] | 2.6 | leader completeness |
| no-truncate | default | 50 | [3 1 1 2 1] | 1.6 | log matching |
| snapshot-keeps-suffix | snapshot | 50 | [14 2 44 3 14] | 15.4 | log matching |
