# 10. Snapshots and log compaction

Status: accepted

## Decision

- **The host serializes, the core compacts.** The core cannot read the state machine, so the simulator serializes it after every `SnapshotEvery` applied entries and hands the bytes over as an `EvCompact` event. The core ignores one that is older than its current snapshot or newer than what it has applied.
- **One disk operation.** `OpSnapshot` stores the snapshot and drops the covered log together, so a crash can never leave one without the other. It says whether to keep the rest of the log, so the core and the disk cannot decide differently.
- **Whole snapshots.** InstallSnapshot carries the snapshot in one message. Chunking (the `offset` and `done` fields of Figure 13) solves a transport problem that virtual messages do not have.
- **A follower ignores a snapshot at or below its commit index** and answers with that commit index, which the current leader is certain to share. Figure 13 would reset the state machine; that is safe, but pointless work.
- **Sessions are part of the snapshot.** Without them, a retry arriving after a restore would run a second time.
- **Off by default**, so seeds recorded before snapshots existed replay unchanged.

## Checking

The checker never forgets entries. Where a snapshot replaces part of a log, it substitutes the committed prefix the snapshot claims to stand for, after checking that the snapshot's last index and term really were committed. All five invariants then work as before. It also requires every snapshot at a given index to be byte-identical, whichever node produced it.

A fifth seeded bug, `snapshot-keeps-suffix`, skips the check that the log agrees with an installed snapshot before keeping what follows it.
