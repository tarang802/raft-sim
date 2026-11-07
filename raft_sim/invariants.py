"""Raft's safety properties (paper, Figure 3), checked as the simulation runs."""

from __future__ import annotations

from itertools import combinations
from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from .node import Entry, RaftNode


class InvariantViolation(AssertionError):
    def __init__(self, invariant: str, time: float, detail: str) -> None:
        super().__init__(f"{invariant} violated at {time:.1f}ms: {detail}")
        self.invariant = invariant
        self.time = time
        self.detail = detail


class InvariantChecker:
    def __init__(self) -> None:
        self.leaders: dict[int, int] = {}  # term -> leader id
        self.committed: dict[int, Entry] = {}  # index -> entry, as seen by any leader
        self.applied: dict[int, Entry] = {}  # index -> entry, as applied by any node

    def on_leader(self, node: RaftNode, now: float) -> None:
        """Election safety and leader completeness."""
        term = node.current_term
        other = self.leaders.setdefault(term, node.id)
        if other != node.id:
            raise InvariantViolation("election safety", now, f"nodes {other} and {node.id} both lead term {term}")
        for index, entry in self.committed.items():
            if index > len(node.log) or node.log[index - 1] != entry:
                raise InvariantViolation(
                    "leader completeness", now,
                    f"node {node.id} leads term {term} but lacks committed entry {index} {entry}",
                )

    def on_commit(self, node: RaftNode, index: int, now: float) -> None:
        for i in range(1, index + 1):
            entry = node.log[i - 1]
            known = self.committed.setdefault(i, entry)
            if known != entry:
                raise InvariantViolation(
                    "commit safety", now, f"index {i} committed as {known} and later as {entry} by node {node.id}"
                )

    def on_apply(self, node: RaftNode, index: int, now: float) -> None:
        entry = node.log[index - 1]
        known = self.applied.setdefault(index, entry)
        if known != entry:
            raise InvariantViolation(
                "state machine safety", now, f"node {node.id} applied {entry} at index {index}, another applied {known}"
            )

    def check_log_matching(self, nodes: list[RaftNode], now: float) -> None:
        """If two logs hold an entry with the same index and term, they are identical up to it."""
        for a, b in combinations(nodes, 2):
            for i in range(min(len(a.log), len(b.log)), 0, -1):
                if a.log[i - 1].term == b.log[i - 1].term:
                    if a.log[:i] != b.log[:i]:
                        raise InvariantViolation(
                            "log matching", now, f"nodes {a.id} and {b.id} agree on the term at {i} but differ before it"
                        )
                    break
