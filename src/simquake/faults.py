"""Faults, and random plans made out of them.

I made a plan an explicit list of faults instead of rolling dice during the run.
You can read it, you can write one by hand, and the shrinker can take events out
one at a time.
"""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from dataclasses import asdict, dataclass, field
from typing import Any

from .errors import SimulationError
from .rng import stream

KINDS = {
    "kill": "process killed (kill -9); unsynced writes survive in the page cache",
    "power": "power loss; unsynced writes may vanish and peers hear nothing",
    "pause": "process frozen, like a long GC pause or SIGSTOP",
    "partition": "the hosts are cut off from the other targets, in both directions",
    "oneway": "traffic from the hosts to the other targets is dropped; replies get through",
    "slow": "extra latency on every link of the host (amount in seconds)",
    "clock": "the wall clock jumps by `amount` seconds, until the process restarts",
}

DEFAULT_WEIGHTS: dict[str, float] = {
    "kill": 2,
    "power": 2,
    "pause": 1,
    "partition": 3,
    "oneway": 1,
    "slow": 1,
}


@dataclass(frozen=True, slots=True)
class Fault:
    """``hosts`` is who it hits. ``others`` is the far side of a partition."""

    at: float
    kind: str
    hosts: tuple[str, ...]
    duration: float = 1.0
    others: tuple[str, ...] = ()
    amount: float = 0.0

    def __post_init__(self) -> None:
        if self.kind not in KINDS:
            raise SimulationError(f"unknown fault kind {self.kind!r}; expected one of {sorted(KINDS)}")
        if self.kind in ("partition", "oneway") and not self.others:
            raise SimulationError(f"a {self.kind} fault needs `others`, the hosts on the far side")

    def __str__(self) -> str:
        text = f"t={self.at:<8.3f} {self.kind:<9} {','.join(self.hosts)}"
        if self.others:
            text += f" | {','.join(self.others)}"
        if self.amount:
            text += f" by {self.amount:+.3f}s"
        if self.kind != "clock":
            text += f" for {self.duration:.3f}s"
        return text

    def to_json(self) -> dict[str, Any]:
        return asdict(self)

    @classmethod
    def from_json(cls, data: Mapping[str, Any]) -> Fault:
        return cls(**{**data, "hosts": tuple(data["hosts"]), "others": tuple(data.get("others", ()))})


@dataclass(frozen=True)
class FaultConfig:
    """How to generate a random plan.

    Faults start between ``start`` and ``stop`` and are all over by ``stop``, so a
    scenario can wait until then and check that the system recovers.

    With ``swarm`` every seed gets its own character: a random subset of the fault
    kinds, its own intensity and its own typical duration. Plans that all follow the
    same average mix look alike, and some bugs need an unusual one, such as a burst
    of short power cuts and nothing else. The idea is from "Swarm Testing" (Groce et
    al., 2012).
    """

    targets: Sequence[str]
    start: float = 0.5
    stop: float = 20.0
    mean_interval: float = 1.5
    max_duration: float = 5.0
    weights: Mapping[str, float] = field(default_factory=lambda: dict(DEFAULT_WEIGHTS))
    swarm: bool = True

    def generate(self, seed: int) -> list[Fault]:
        rng = stream(seed, "faults")
        kinds = sorted(self.weights)
        mean_interval, max_duration = self.mean_interval, self.max_duration
        if self.swarm:
            kinds = [k for k in kinds if rng.random() < 0.5] or [rng.choice(kinds)]
            mean_interval *= 2 ** rng.uniform(-3, 1)
            max_duration *= 2 ** rng.uniform(-4, 0)
        weights = [self.weights[k] for k in kinds]
        plan: list[Fault] = []
        now = self.start
        while True:
            now += rng.expovariate(1 / mean_interval)
            if now >= self.stop - 0.05:
                return plan
            kind = rng.choices(kinds, weights)[0]
            # Squaring gives mostly short faults, but I still want a few long ones.
            duration = min(0.05 + max_duration * rng.random() ** 2, self.stop - now)
            hosts: tuple[str, ...] = (rng.choice(list(self.targets)),)
            others: tuple[str, ...] = ()
            amount = 0.0
            if kind in ("partition", "oneway"):
                if len(self.targets) < 2:
                    continue
                size = rng.randint(1, max(1, len(self.targets) // 2))
                chosen = set(rng.sample(list(self.targets), size))
                hosts = tuple(t for t in self.targets if t in chosen)
                others = tuple(t for t in self.targets if t not in chosen)
            elif kind == "slow":
                amount = round(rng.uniform(0.02, 0.5), 3)
            elif kind == "clock":
                amount = round(rng.uniform(-5, 5), 3)
            plan.append(Fault(round(now, 3), kind, hosts, round(duration, 3), others, amount))
