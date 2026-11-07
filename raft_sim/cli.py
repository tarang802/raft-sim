"""Command line: `raft-sim run` replays one seed, `raft-sim fuzz` hunts for safety violations."""

from __future__ import annotations

import argparse
import sys

from .chaos import Chaos, Workload
from .invariants import InvariantViolation
from .sim import Config, Simulator


def build(args: argparse.Namespace, seed: int) -> tuple[Simulator, Workload]:
    cfg = Config(nodes=args.nodes, drop_rate=args.drop, duplicate_rate=args.dup)
    sim = Simulator(cfg, seed=seed)
    workload = Workload(until=args.duration)
    workload.install(sim)
    if args.chaos:
        Chaos(until=args.duration * 0.7).install(sim)
    return sim, workload


def summarize(sim: Simulator, workload: Workload) -> str:
    leader = sim.leader()
    commits = [n.commit_index for n in sim.nodes]
    applied = len(max((n.applied for n in sim.nodes), key=len))
    elections = sum(1 for e in sim.events if e.kind == "leader")
    return "\n".join([
        f"seed {sim.seed}: {sim.now:.0f}ms simulated, {len(sim.nodes)} nodes",
        f"  leader      node {leader.id} (term {leader.current_term})" if leader else "  leader      none",
        f"  elections   {elections} leaders elected",
        f"  commands    {len(workload.accepted)} accepted, {applied} applied",
        f"  commit idx  {commits}",
        f"  messages    {sim.stats.sent} sent, {sim.stats.dropped} dropped, {sim.stats.duplicated} duplicated",
    ])


def cmd_run(args: argparse.Namespace) -> int:
    sim, workload = build(args, args.seed)
    printed = 0
    try:
        while sim.now < args.duration and sim.step():
            if not args.quiet:
                for event in sim.events[printed:]:
                    print(event)
            printed = len(sim.events)
    except InvariantViolation as v:
        for event in sim.events[printed:]:
            print(event)
        print(f"\nSAFETY VIOLATION: {v}", file=sys.stderr)
        return 1
    print()
    print(summarize(sim, workload))
    return 0


def cmd_fuzz(args: argparse.Namespace) -> int:
    failures = 0
    for seed in range(args.start, args.start + args.seeds):
        sim, _ = build(args, seed)
        try:
            sim.run(args.duration)
        except InvariantViolation as v:
            failures += 1
            print(f"seed {seed}: {v}")
    print(f"{args.seeds} seeds, {failures} violations")
    return 1 if failures else 0


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(prog="raft-sim", description=__doc__)
    common = argparse.ArgumentParser(add_help=False)
    common.add_argument("--nodes", type=int, default=5)
    common.add_argument("--duration", type=float, default=5000.0, help="virtual milliseconds")
    common.add_argument("--drop", type=float, default=0.0, help="probability a message is lost")
    common.add_argument("--dup", type=float, default=0.0, help="probability a message is delivered twice")
    common.add_argument("--chaos", action="store_true", help="random crashes, restarts and partitions")
    sub = parser.add_subparsers(dest="command", required=True)

    run = sub.add_parser("run", parents=[common], help="simulate one seed and print the timeline")
    run.add_argument("--seed", type=int, default=0)
    run.add_argument("-q", "--quiet", action="store_true", help="summary only")
    run.set_defaults(func=cmd_run)

    fuzz = sub.add_parser("fuzz", parents=[common], help="run many seeds and report violations")
    fuzz.add_argument("--seeds", type=int, default=200)
    fuzz.add_argument("--start", type=int, default=0)
    fuzz.set_defaults(func=cmd_fuzz)

    args = parser.parse_args(argv)
    return args.func(args)


if __name__ == "__main__":
    raise SystemExit(main())
