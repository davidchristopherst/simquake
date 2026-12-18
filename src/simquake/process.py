"""Simulated operating-system processes.

I track ownership with a context variable. A task copies the context of whoever
created it, so anything a process starts, even from deep inside a library, belongs
to that process and dies with it. You don't have to register anything.
"""

from __future__ import annotations

import random
from contextvars import ContextVar

from .rng import stream


class Process:
    """One incarnation of a program running on a host."""

    __slots__ = ("alive", "clock_skew", "host", "paused", "pid", "rng")

    def __init__(self, host: str, pid: int, seed: int, clock_skew: float = 0.0) -> None:
        self.host = host
        self.pid = pid
        self.alive = True
        self.paused = False
        self.clock_skew = clock_skew
        self.rng: random.Random = stream(seed, "process", host, pid)

    def __repr__(self) -> str:
        return f"<Process {self.host}#{self.pid} {'alive' if self.alive else 'dead'}>"


current_process: ContextVar[Process | None] = ContextVar("simquake_process", default=None)
