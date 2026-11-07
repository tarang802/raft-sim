"""Deterministic discrete-event simulator: virtual clock, lossy network, faults."""

from __future__ import annotations

import heapq
import itertools
import random
from dataclasses import dataclass, field
from typing import Any, Callable

from .invariants import InvariantChecker
from .node import RaftNode, Role


@dataclass
class Config:
    nodes: int = 5
    election_timeout: tuple[float, float] = (150.0, 300.0)
    heartbeat: float = 50.0
    delay: tuple[float, float] = (1.0, 15.0)
    drop_rate: float = 0.0
    duplicate_rate: float = 0.0
    max_batch: int = 64
    # How often (virtual ms) to run the whole-cluster log matching check.
    check_interval: float = 10.0


@dataclass
class Event:
    time: float
    kind: str
    data: dict[str, Any] = field(default_factory=dict)

    def __str__(self) -> str:
        details = " ".join(f"{k}={v}" for k, v in self.data.items())
        return f"{self.time:9.1f}ms  {self.kind:<10} {details}"


class Timer:
    __slots__ = ("cancelled",)

    def __init__(self) -> None:
        self.cancelled = False

    def cancel(self) -> None:
        self.cancelled = True


@dataclass
class Stats:
    sent: int = 0
    delivered: int = 0
    dropped: int = 0
    duplicated: int = 0


class Simulator:
    def __init__(self, config: Config | None = None, seed: int = 0, check: bool = True) -> None:
        self.cfg = config or Config()
        self.seed = seed
        self.rng = random.Random(seed)
        self.now = 0.0
        self._queue: list[tuple[float, int, Timer, Callable[..., None], tuple]] = []
        self._seq = itertools.count()
        self.events: list[Event] = []
        self.stats = Stats()
        self._group: dict[int, int] = {}  # node id -> partition group; empty means fully connected
        self.checker = InvariantChecker() if check else None

        ids = range(self.cfg.nodes)
        self.nodes = [RaftNode(i, ids, self) for i in ids]
        for node in self.nodes:
            node.start()
        if self.checker:
            self.schedule(self.cfg.check_interval, self._periodic_check)

    # -- event loop ---------------------------------------------------------

    def schedule(self, delay: float, fn: Callable[..., None], *args: Any) -> Timer:
        timer = Timer()
        heapq.heappush(self._queue, (self.now + delay, next(self._seq), timer, fn, args))
        return timer

    def step(self) -> bool:
        while self._queue:
            t, _, timer, fn, args = heapq.heappop(self._queue)
            if timer.cancelled:
                continue
            self.now = t
            fn(*args)
            return True
        return False

    def run(self, until: float) -> None:
        while self._queue and self._queue[0][0] <= until:
            self.step()
        self.now = max(self.now, until)

    def run_for(self, duration: float) -> None:
        self.run(self.now + duration)

    def _periodic_check(self) -> None:
        assert self.checker is not None
        self.checker.check_log_matching(self.nodes, self.now)
        self.schedule(self.cfg.check_interval, self._periodic_check)

    def record(self, kind: str, **data: Any) -> None:
        self.events.append(Event(self.now, kind, data))

    # -- network ------------------------------------------------------------

    def connected(self, a: int, b: int) -> bool:
        return self._group.get(a, 0) == self._group.get(b, 0)

    def send(self, src: int, dst: int, msg: Any) -> None:
        self.stats.sent += 1
        if not self.connected(src, dst) or self.rng.random() < self.cfg.drop_rate:
            self.stats.dropped += 1
            return
        copies = 1
        if self.rng.random() < self.cfg.duplicate_rate:
            copies = 2
            self.stats.duplicated += 1
        lo, hi = self.cfg.delay
        for _ in range(copies):
            self.schedule(self.rng.uniform(lo, hi), self._deliver, src, dst, msg)

    def _deliver(self, src: int, dst: int, msg: Any) -> None:
        node = self.nodes[dst]
        # A partition that formed while the message was in flight still cuts it off.
        if not node.alive or not self.connected(src, dst):
            self.stats.dropped += 1
            return
        self.stats.delivered += 1
        node.receive(msg)

    # -- faults -------------------------------------------------------------

    def crash(self, node_id: int) -> None:
        if self.nodes[node_id].alive:
            self.nodes[node_id].crash()
            self.record("crash", node=node_id)

    def restart(self, node_id: int) -> None:
        if not self.nodes[node_id].alive:
            self.nodes[node_id].restart()
            self.record("restart", node=node_id)

    def partition(self, *groups: list[int] | set[int] | tuple[int, ...]) -> None:
        """Split the cluster; nodes not listed in any group form a group of their own."""
        self._group = {n: g + 1 for g, members in enumerate(groups) for n in members}
        self.record("partition", groups=[sorted(g) for g in groups])

    def heal(self) -> None:
        if self._group:
            self._group = {}
            self.record("heal")

    # -- clients ------------------------------------------------------------

    def leader(self) -> RaftNode | None:
        """The live leader with the highest term, if any (a stale one may linger in a minority)."""
        leaders = [n for n in self.nodes if n.alive and n.role is Role.LEADER]
        return max(leaders, key=lambda n: n.current_term, default=None)

    def submit(self, command: Any, via: int | None = None) -> bool:
        node = self.nodes[via] if via is not None else self.leader()
        return bool(node and node.alive and node.client_submit(command))

    # -- hooks called by nodes ----------------------------------------------

    def on_leader(self, node: RaftNode) -> None:
        self.record("leader", node=node.id, term=node.current_term)
        if self.checker:
            self.checker.on_leader(node, self.now)

    def on_commit(self, node: RaftNode, index: int) -> None:
        if self.checker:
            self.checker.on_commit(node, index, self.now)

    def on_apply(self, node: RaftNode, index: int) -> None:
        if self.checker:
            self.checker.on_apply(node, index, self.now)
