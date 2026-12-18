"""Cuts a failing run down to the smallest fault plan that still fails the same way."""

from __future__ import annotations

from dataclasses import dataclass, replace

from .faults import Fault
from .scenario import Result, Scenario


@dataclass
class Shrunk:
    result: Result
    original: Result
    runs: int


class _Shrinker:
    def __init__(self, scenario: Scenario, failing: Result, max_runs: int) -> None:
        self.scenario = scenario
        self.signature = failing.signature
        self.best = failing
        self.runs = 0
        self.max_runs = max_runs

    @property
    def exhausted(self) -> bool:
        return self.runs >= self.max_runs

    def attempt(self, plan: list[Fault], *, calm: bool | None = None, other_seeds: int = 0) -> bool:
        """Keep ``plan`` if it fails the same way, under this seed or a few others."""
        calm = self.best.calm if calm is None else calm
        for seed in [self.best.seed, *range(other_seeds)]:
            if self.exhausted:
                return False
            self.runs += 1
            result = self.scenario.run(seed, plan, calm=calm, **self.best.params)
            if result.signature == self.signature:
                self.best = result
                return True
        return False

    def drop_late_faults(self) -> None:
        """Faults after the failure cannot have caused it."""
        plan = [f for f in self.best.plan if f.at <= self.best.virtual_time]
        if len(plan) < len(self.best.plan):
            self.attempt(plan)

    def keep_last_faults(self, other_seeds: int) -> None:
        """Try just the final few faults: the ones right before a failure usually cause it."""
        for count in (1, 2, 3, 4, 6):
            plan = self.best.plan
            if count < len(plan) and self.attempt(plan[-count:], other_seeds=other_seeds):
                return

    def remove_faults(self, other_seeds: int) -> bool:
        """Delta debugging: drop large chunks first, then smaller ones, then single faults."""
        initial = len(self.best.plan)
        size = max(1, initial // 2)
        while self.best.plan and not self.exhausted:
            start, removed = 0, False
            while start < len(self.best.plan):
                plan = self.best.plan
                if self.attempt([*plan[:start], *plan[start + size :]], other_seeds=other_seeds):
                    removed = True
                else:
                    start += size
            if size > 1:
                size //= 2
            elif not removed:
                break
        return len(self.best.plan) < initial

    def shorten_faults(self) -> bool:
        shortened = False
        for index in range(len(self.best.plan)):
            for factor in (0.1, 0.5):
                plan = self.best.plan
                shorter = replace(plan[index], duration=round(plan[index].duration * factor, 3))
                if shorter.kind == "clock" or shorter.duration < 0.01:
                    continue
                if self.attempt([*plan[:index], shorter, *plan[index + 1 :]]):
                    shortened = True
                    break
        return shortened


def shrink(scenario: Scenario, failing: Result, *, max_runs: int = 1500, other_seeds: int = 8) -> Shrunk:
    """Simplify ``failing`` as far as ``max_runs`` allows.

    1. Remove faults. Removing one shifts the timing of everything after it, so a
       smaller plan that could fail often misses by luck. Once the original seed
       stops helping, every candidate is therefore also tried under ``other_seeds``
       different noise seeds. The plan is explicit and does not depend on the seed.
    2. Turn off background noise, so that only the plan matters.
    3. Shorten the faults that remain.

    Every candidate is a full deterministic run and is accepted only if it fails with
    the same signature, so the result is always a real reproduction.
    """
    if failing.ok:
        raise ValueError("cannot shrink a run that passed")
    shrinker = _Shrinker(scenario, failing, max_runs)
    shrinker.drop_late_faults()
    shrinker.remove_faults(other_seeds=0)
    if len(shrinker.best.plan) > 4:
        shrinker.keep_last_faults(other_seeds=8 * other_seeds)
    while shrinker.remove_faults(other_seeds=other_seeds):
        shrinker.drop_late_faults()
    if not shrinker.best.calm:
        shrinker.attempt(shrinker.best.plan, calm=True, other_seeds=other_seeds)
    while shrinker.shorten_faults():
        pass
    return Shrunk(shrinker.best, failing, shrinker.runs)
