"""Turns a coroutine function into something you can run under many seeds."""

from __future__ import annotations

import ast
import importlib
import importlib.util
import sys
from collections.abc import Awaitable, Callable, Iterable
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

from .environment import real_perf_counter, simulated_environment
from .errors import Failure, SimulationError
from .faults import Fault, FaultConfig
from .network import NetworkConfig
from .simulation import Simulation
from .trace import Trace


@dataclass
class Result:
    """The outcome of one run."""

    seed: int
    plan: list[Fault]
    calm: bool
    params: dict[str, Any]
    digest: str
    virtual_time: float
    steps: int
    wall_time: float
    signature: str | None = None
    message: str = ""
    trace: Trace | None = field(default=None, repr=False)

    @property
    def ok(self) -> bool:
        return self.signature is None


class Scenario:
    def __init__(
        self,
        function: Callable[..., Awaitable[Any]],
        *,
        faults: FaultConfig | None = None,
        network: NetworkConfig | None = None,
        time_limit: float = 3600.0,
        max_steps: int = 5_000_000,
    ) -> None:
        self.function = function
        self.name = function.__name__
        self.faults = faults
        self.network = network
        self.time_limit = time_limit
        self.max_steps = max_steps
        self.__doc__ = function.__doc__

    def plan_for(self, seed: int) -> list[Fault]:
        return self.faults.generate(seed) if self.faults else []

    def run(
        self, seed: int, plan: Iterable[Fault] | None = None, *, calm: bool = False, **params: Any
    ) -> Result:
        """Run once. The same arguments always produce the same run.

        ``calm`` switches off latency jitter, segment splitting, datagram loss and
        random scheduling, which leaves the fault plan as the only disturbance.
        """
        faults = self.plan_for(seed) if plan is None else list(plan)
        sim = Simulation(
            seed,
            faults,
            network=self.network,
            calm=calm,
            time_limit=self.time_limit,
            max_steps=self.max_steps,
        )
        started = real_perf_counter()
        signature, message = None, ""

        async def main() -> None:
            # Runs after the scenario's first step, by which time its hosts exist.
            sim.loop.call_soon(sim.schedule_faults)
            await self.function(sim, **params)

        with simulated_environment(sim.loop):
            try:
                sim.loop.run_until_complete(main())
            except SimulationError:
                raise
            except Failure as failure:
                signature, message = failure.signature, str(failure)
            except Exception as error:
                signature = f"exception:{type(error).__name__}"
                message = f"{type(error).__name__}: {error}"
        if signature is not None:
            sim.trace.add(sim.now, "failure", sim.loop.kernel.host, message)
        return Result(
            seed=seed,
            plan=faults,
            calm=calm,
            params=params,
            digest=sim.trace.digest,
            virtual_time=sim.now,
            steps=sim.loop.steps,
            wall_time=real_perf_counter() - started,
            signature=signature,
            message=message,
            trace=sim.trace,
        )


def scenario(
    *,
    faults: FaultConfig | None = None,
    network: NetworkConfig | None = None,
    time_limit: float = 3600.0,
    max_steps: int = 5_000_000,
) -> Callable[[Callable[..., Awaitable[Any]]], Scenario]:
    """Decorate ``async def f(sim, **params)`` to make it a :class:`Scenario`.

    Add every host before the first ``await``; the fault plan is scheduled then.
    """

    def wrap(function: Callable[..., Awaitable[Any]]) -> Scenario:
        return Scenario(function, faults=faults, network=network, time_limit=time_limit, max_steps=max_steps)

    return wrap


def load_scenario(target: str) -> Scenario:
    """Load ``package.module:name`` or ``path/to/file.py:name``."""
    location, separator, name = target.rpartition(":")
    if not separator:
        raise SimulationError(f"{target!r} should look like module:scenario or file.py:scenario")
    if location.endswith(".py"):
        path = Path(location).resolve()
        spec = importlib.util.spec_from_file_location(path.stem, path)
        if spec is None or spec.loader is None or not path.exists():
            raise SimulationError(f"cannot load {location}")
        sys.path.insert(0, str(path.parent))
        module = importlib.util.module_from_spec(spec)
        sys.modules[path.stem] = module
        spec.loader.exec_module(module)
    else:
        if "" not in sys.path:
            sys.path.insert(0, "")
        try:
            module = importlib.import_module(location)
        except ModuleNotFoundError as error:
            raise SimulationError(f"cannot import {location}: {error}") from error
    found = getattr(module, name, None)
    if not isinstance(found, Scenario):
        raise SimulationError(f"{name!r} in {location} is not a @scenario")
    return found


def parse_params(pairs: Iterable[str]) -> dict[str, Any]:
    params: dict[str, Any] = {}
    for pair in pairs:
        key, separator, text = pair.partition("=")
        if not separator:
            raise SimulationError(f"parameter {pair!r} should look like key=value")
        try:
            params[key] = ast.literal_eval(text)
        except (ValueError, SyntaxError):
            params[key] = text
    return params
