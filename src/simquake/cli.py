"""Command line interface: ``simquake run``, ``replay`` and ``verify``."""

from __future__ import annotations

import argparse
import os
import sys
from pathlib import Path

from .errors import SimulationError
from .explore import Artifact, describe, explore, save_artifact
from .scenario import Result, load_scenario, parse_params
from .shrink import shrink
from .timeline import render_svg


def main(argv: list[str] | None = None) -> int:
    args = _parser().parse_args(argv)
    if os.environ.get("PYTHONHASHSEED") != "0" and argv is None:
        # Set iteration order depends on the hash seed, and Python picks a new one for
        # every process. I restart with a fixed seed so that replays match.
        os.environ["PYTHONHASHSEED"] = "0"
        os.execv(sys.executable, [sys.executable, "-m", "simquake", *sys.argv[1:]])
    try:
        code: int = args.command(args)
        return code
    except SimulationError as error:
        print(f"simquake: {error}", file=sys.stderr)
        return 2
    except KeyboardInterrupt:
        return 130


def _parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="simquake", description="Deterministic simulation testing for asyncio programs."
    )
    commands = parser.add_subparsers(required=True, metavar="command")

    run = commands.add_parser("run", help="run a scenario under many seeds and shrink the first failure")
    run.add_argument("target", help="module:scenario or path/to/file.py:scenario")
    run.add_argument("-n", "--seeds", type=int, default=200, help="number of seeds (default: 200)")
    run.add_argument("-s", "--start", type=int, default=0, help="first seed (default: 0)")
    run.add_argument("-j", "--workers", type=int, default=os.cpu_count() or 1)
    run.add_argument("-p", "--param", action="append", default=[], metavar="KEY=VALUE")
    run.add_argument("-o", "--out", type=Path, default=Path("failures"), help="where to write failures")
    run.add_argument("--no-shrink", action="store_true")
    run.add_argument("--keep-going", action="store_true", help="run every seed even after a failure")
    run.set_defaults(command=_run)

    replay = commands.add_parser("replay", help="reproduce a saved failure and print its timeline")
    replay.add_argument("artifact", type=Path)
    replay.add_argument("--network", action="store_true", help="include every message")
    replay.add_argument("--last", type=int, default=60, help="how many events to print (default: 60)")
    replay.add_argument("--svg", type=Path, help="also draw a space-time diagram")
    replay.add_argument("--from", dest="start", type=float, help="start of the diagram, in seconds")
    replay.add_argument("--to", dest="stop", type=float, help="end of the diagram, in seconds")
    replay.set_defaults(command=_replay)

    verify = commands.add_parser("verify", help="run seeds twice and check that the runs are identical")
    verify.add_argument("target")
    verify.add_argument("-n", "--seeds", type=int, default=10)
    verify.add_argument("-p", "--param", action="append", default=[], metavar="KEY=VALUE")
    verify.set_defaults(command=_verify)
    return parser


def _run(args: argparse.Namespace) -> int:
    params = parse_params(args.param)
    seeds = range(args.start, args.start + args.seeds)
    summary = explore(
        args.target, seeds, params, workers=args.workers, max_failures=0 if args.keep_going else 1
    )
    rate = summary.runs / summary.wall_time if summary.wall_time else 0.0
    print(
        f"{summary.runs} runs, {summary.virtual_time:,.0f}s of simulated time in "
        f"{summary.wall_time:.1f}s ({rate:.0f} runs/s, {summary.steps:,} events)"
    )
    if not summary.failures:
        print("no failures")
        return 0
    if args.keep_going:
        _tally(summary.failures)

    first = summary.failures[0]
    scenario = load_scenario(args.target)
    print(f"\nseed {first.seed} failed with {len(first.plan)} faults: {first.signature}")
    # I run it again here to get the trace, and to notice early if it is not deterministic.
    result = scenario.run(first.seed, **params)
    if result.digest != first.digest:
        print("warning: the failure did not replay identically; try `simquake verify`", file=sys.stderr)
    if not args.no_shrink and not result.ok:
        small = shrink(scenario, result)
        print(f"shrunk to {len(small.result.plan)} faults in {small.runs} runs")
        result = small.result
    print("\n" + describe(scenario.name, result, last=25))
    path = args.out / f"{scenario.name}-{result.seed}.json"
    save_artifact(path, args.target, result)
    print(f"replay with: simquake replay {path}")
    return 1


def _tally(failures: list[Result]) -> None:
    counts: dict[str, int] = {}
    for failure in failures:
        counts[str(failure.signature)] = counts.get(str(failure.signature), 0) + 1
    for signature, count in sorted(counts.items(), key=lambda item: -item[1]):
        print(f"{count:6} x {signature}")


def _replay(args: argparse.Namespace) -> int:
    artifact = Artifact.load(args.artifact)
    result = artifact.replay()
    assert result.trace is not None
    print(result.trace.format(network=args.network, last=args.last))
    print()
    if args.svg:
        args.svg.write_text(render_svg(result, start=args.start, stop=args.stop))
        print(f"wrote {args.svg}")
    if result.digest == artifact.digest:
        print(f"reproduced exactly: {result.signature}")
        return 0
    if result.signature == artifact.signature:
        print(f"still fails with {result.signature}, but the run differs (the code has changed)")
        return 0
    print(f"did not reproduce: expected {artifact.signature}, got {result.signature or 'a passing run'}")
    return 1


def _verify(args: argparse.Namespace) -> int:
    scenario, params = load_scenario(args.target), parse_params(args.param)
    for seed in range(args.seeds):
        first, second = scenario.run(seed, **params), scenario.run(seed, **params)
        if first.digest != second.digest:
            assert first.trace is not None and second.trace is not None
            print(f"seed {seed} is not deterministic")
            for a, b in zip(first.trace.events, second.trace.events, strict=False):
                if a != b:
                    print(f"first difference:\n  {a}\n  {b}")
                    break
            return 1
    print(f"{args.seeds} seeds ran twice with identical results")
    return 0
