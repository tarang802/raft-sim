# 4. A new leader appends a no-op

Status: accepted

## Context

Section 5.4.2: a leader commits entries from earlier terms only by committing an entry from its own term. Without client traffic, those entries could stay uncommitted indefinitely.

## Decision

On election, the leader appends an entry with nil `Data` in its own term (section 8 suggests the same for reads). The KV layer skips nil entries.

## Consequences

Old entries commit promptly after an election. The no-op also hides the Figure 8 bug from casual testing, because a new leader usually sends the old entries and the no-op in one batch. The Figure 8 scenario therefore uses single-entry batches (ADR 8).
