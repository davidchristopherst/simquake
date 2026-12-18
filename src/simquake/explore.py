"""Runs a scenario under lots of seeds and keeps whatever fails."""

from __future__ import annotations

import json
import multiprocessing
import sys
from collections.abc import Iterable, Iterator
from dataclasses import dataclass, field, replace
from pathlib import Path
from typing import Any

from .environment import real_perf_counter
from .errors import SimulationError
from .faults import Fault
from .scenario import Result, Scenario, load_scenario
from .shrink import shrink

ARTIFACT_VERSION = 1


@dataclass
class Summary:
    runs: int = 0
    steps: int = 0
    virtual_time: float = 0.0
    wall_time: float = 0.0
    failures: list[Result] = field(default_factory=list)

    def add(self, result: Result) -> None:
        self.runs += 1
        self.steps += result.steps
        self.virtual_time += result.virtual_time
        if not result.ok:
            self.failures.append(result)


_worker_scenario: Scenario | None = None
_worker_params: dict[str, Any] = {}


def _start_worker(target: str, params: dict[str, Any], path: list[str]) -> None:
    global _worker_scenario, _worker_params
    sys.path[:] = path
    _worker_scenario, _worker_params = load_scenario(target), params


def _work(seed: int) -> Result:
    assert _worker_scenario is not None
    # Traces are large and can be regenerated, so they stay in the worker.
    return replace(_worker_scenario.run(seed, **_worker_params), trace=None)


def run_seeds(target: str, seeds: Iterable[int], params: dict[str, Any], workers: int) -> Iterator[Result]:
    """Yield results in seed order, whatever the number of workers."""
    # Load it here too, even when workers do the running. I hit this one myself: a pool
    # keeps replacing workers that fail to start, so a typo in the target hung forever.
    scenario = load_scenario(target)
    if workers <= 1:
        for seed in seeds:
            yield replace(scenario.run(seed, **params), trace=None)
        return
    context = multiprocessing.get_context("spawn")
    with context.Pool(workers, _start_worker, (target, params, sys.path[:])) as pool:
        yield from pool.imap(_work, seeds, chunksize=4)


def explore(
    target: str, seeds: Iterable[int], params: dict[str, Any], *, workers: int = 1, max_failures: int = 1
) -> Summary:
    summary = Summary()
    started = real_perf_counter()
    for result in run_seeds(target, seeds, params, workers):
        summary.add(result)
        if max_failures and len(summary.failures) >= max_failures:
            break
    summary.wall_time = real_perf_counter() - started
    return summary


def save_artifact(path: Path, target: str, result: Result) -> None:
    """Write everything needed to reproduce ``result``."""
    path.parent.mkdir(parents=True, exist_ok=True)
    data = {
        "version": ARTIFACT_VERSION,
        "target": target,
        "params": result.params,
        "seed": result.seed,
        "calm": result.calm,
        "signature": result.signature,
        "message": result.message,
        "digest": result.digest,
        "plan": [fault.to_json() for fault in result.plan],
    }
    path.write_text(json.dumps(data, indent=2) + "\n")


@dataclass
class Artifact:
    target: str
    params: dict[str, Any]
    seed: int
    calm: bool
    signature: str | None
    digest: str
    plan: list[Fault]

    @classmethod
    def load(cls, path: Path) -> Artifact:
        try:
            data = json.loads(path.read_text())
        except (OSError, ValueError) as error:
            raise SimulationError(f"cannot read {path}: {error}") from error
        if data.get("version") != ARTIFACT_VERSION:
            raise SimulationError(f"{path} was written by an incompatible version")
        plan = [Fault.from_json(f) for f in data["plan"]]
        return cls(
            data["target"],
            data["params"],
            data["seed"],
            data["calm"],
            data["signature"],
            data["digest"],
            plan,
        )

    def replay(self) -> Result:
        return load_scenario(self.target).run(self.seed, self.plan, calm=self.calm, **self.params)


def check(
    scenario: Scenario, seeds: Iterable[int] = range(100), *, shrink_runs: int = 1500, **params: Any
) -> Summary:
    """Run a scenario from an ordinary unit test.

    Raises ``AssertionError`` describing the shrunk failure and its timeline.
    """
    summary = Summary()
    started = real_perf_counter()
    for seed in seeds:
        result = scenario.run(seed, **params)
        summary.add(replace(result, trace=None))
        if not result.ok:
            small = shrink(scenario, result, max_runs=shrink_runs).result
            raise AssertionError(describe(scenario.name, small))
    summary.wall_time = real_perf_counter() - started
    return summary


def describe(name: str, result: Result, *, last: int = 40) -> str:
    plan = "\n".join(f"  {fault}" for fault in result.plan) or "  (no faults needed)"
    text = (
        f"{name} failed with seed {result.seed}: {result.message}\n\n"
        f"fault plan{' (no background noise)' if result.calm else ''}:\n{plan}\n"
    )
    if result.trace is not None:
        text += f"\nlast {last} events:\n{result.trace.format(last=last)}\n"
    return text
