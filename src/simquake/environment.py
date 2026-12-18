"""Swaps out everything process-wide that would make a run nondeterministic.

I patch ``time``, the module-level functions in ``random``, and ``os.urandom``
(which also covers ``uuid4`` and ``secrets``), and I hold off garbage collection
until the run is over.

Two things get past this. If you did ``from time import time`` before the run
started, you still have the original function. And C code that reads the clock by
itself, like ``datetime.now``, can't be intercepted from here.
"""

from __future__ import annotations

import gc
import logging
import os
import random
import time
from collections.abc import Callable, Iterator
from contextlib import contextmanager
from typing import Any

from .loop import SimLoop
from .process import Process, current_process

# An arbitrary but plausible wall-clock start: 2025-01-01T00:00:00Z.
EPOCH = 1_735_689_600.0

real_perf_counter = time.perf_counter

_RANDOM_FUNCTIONS = (
    "betavariate", "choice", "choices", "expovariate", "gammavariate", "gauss",
    "getrandbits", "lognormvariate", "normalvariate", "paretovariate", "randbytes",
    "randint", "random", "randrange", "sample", "shuffle", "triangular", "uniform",
    "vonmisesvariate", "weibullvariate",
)  # fmt: skip


class _TraceHandler(logging.Handler):
    """Puts the application's own log lines on the simulation timeline."""

    def __init__(self, loop: SimLoop) -> None:
        super().__init__()
        self._loop = loop

    def emit(self, record: logging.LogRecord) -> None:
        if self._loop.is_closed():
            return
        host = (current_process.get() or self._loop.kernel).host
        self._loop.trace.add(self._loop.time(), "log", host, record.getMessage())


@contextmanager
def simulated_environment(loop: SimLoop, log_level: int = logging.INFO) -> Iterator[None]:
    def process() -> Process:
        return current_process.get() or loop.kernel

    def wall() -> float:
        return EPOCH + loop.time() + process().clock_skew

    def blocking_sleep(seconds: float) -> None:
        raise loop.misuse("time.sleep() would block the event loop; use asyncio.sleep()")

    def urandom(size: int) -> bytes:
        return bytes(process().rng.randbytes(size))

    def dispatch(name: str) -> Callable[..., Any]:
        def call(*args: Any, **kwargs: Any) -> Any:
            return getattr(process().rng, name)(*args, **kwargs)

        return call

    patches: list[tuple[Any, str, Any]] = [
        (time, "time", wall),
        (time, "time_ns", lambda: int(wall() * 1e9)),
        (time, "monotonic", loop.time),
        (time, "monotonic_ns", lambda: int(loop.time() * 1e9)),
        (time, "perf_counter", loop.time),
        (time, "perf_counter_ns", lambda: int(loop.time() * 1e9)),
        (time, "sleep", blocking_sleep),
        (os, "urandom", urandom),
        (random, "_urandom", urandom),
        *((random, name, dispatch(name)) for name in _RANDOM_FUNCTIONS),
    ]
    saved = [(module, name, getattr(module, name)) for module, name, _ in patches]

    root = logging.getLogger()
    saved_handlers, saved_level = root.handlers[:], root.level
    collecting = gc.isenabled()

    # The garbage collector kicks in at unpredictable moments and finalizers can
    # schedule callbacks, so I keep it off until the run is over.
    gc.disable()
    root.handlers[:] = [_TraceHandler(loop)]
    root.setLevel(log_level)
    for module, name, replacement in patches:
        setattr(module, name, replacement)
    try:
        yield
    finally:
        for module, name, original in saved:
            setattr(module, name, original)
        root.handlers[:] = saved_handlers
        root.setLevel(saved_level)
        if collecting:
            gc.enable()
