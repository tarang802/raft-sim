"""Random workloads and fault schedules. Everything draws from the simulator's seeded RNG."""

from __future__ import annotations

from dataclasses import dataclass

from .sim import Simulator


@dataclass
class Chaos:
    """Crash, restart, partition and heal nodes at random until `until`, then repair everything."""

    until: float
    interval: tuple[float, float] = (100.0, 600.0)

    def install(self, sim: Simulator) -> None:
        self._schedule_next(sim)
        sim.schedule(self.until - sim.now, self._repair, sim)

    def _schedule_next(self, sim: Simulator) -> None:
        delay = sim.rng.uniform(*self.interval)
        if sim.now + delay < self.until:
            sim.schedule(delay, self._fault, sim)

    def _fault(self, sim: Simulator) -> None:
        rng = sim.rng
        alive = [n.id for n in sim.nodes if n.alive]
        dead = [n.id for n in sim.nodes if not n.alive]
        actions = ["partition", "heal"]
        if len(alive) > 1:
            actions.append("crash")
        if dead:
            actions += ["restart", "restart"]
        action = rng.choice(actions)
        if action == "crash":
            sim.crash(rng.choice(alive))
        elif action == "restart":
            sim.restart(rng.choice(dead))
        elif action == "partition":
            ids = [n.id for n in sim.nodes]
            rng.shuffle(ids)
            cut = rng.randint(1, len(ids) - 1)
            sim.partition(ids[:cut], ids[cut:])
        else:
            sim.heal()
        self._schedule_next(sim)

    def _repair(self, sim: Simulator) -> None:
        sim.heal()
        for node in sim.nodes:
            sim.restart(node.id)


@dataclass
class Workload:
    """Submit numbered commands to whichever node currently believes it leads."""

    interval: float = 25.0
    until: float = float("inf")

    def __post_init__(self) -> None:
        self.next_id = 0
        self.accepted: list[str] = []

    def install(self, sim: Simulator) -> None:
        sim.schedule(self.interval, self._tick, sim)

    def _tick(self, sim: Simulator) -> None:
        if sim.now >= self.until:
            return
        command = f"cmd-{self.next_id}"
        if sim.submit(command):
            self.next_id += 1
            self.accepted.append(command)
        sim.schedule(self.interval, self._tick, sim)
