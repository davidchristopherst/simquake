"""One simulated world: the hosts, network, disks, faults and the checks on them."""

from __future__ import annotations

import asyncio
import itertools
from collections.abc import Awaitable, Callable, Coroutine, Iterable
from typing import Any

from .disk import SimDisk
from .errors import Failure, InvariantViolation, ProcessCrashed, ProcessKilled, SimulationError
from .faults import Fault
from .history import History
from .loop import SimLoop
from .network import Network, NetworkConfig
from .process import Process, current_process
from .rng import stream
from .trace import Trace

Boot = Callable[["Host"], Awaitable[Any]]


class Host:
    """A machine. Its disk survives crashes; its processes do not."""

    def __init__(self, sim: Simulation, name: str, boot: Boot | None) -> None:
        self.name = name
        self.disk = SimDisk(stream(sim.seed, "disk", name))
        self._sim = sim
        self._boot = boot
        self._pids = itertools.count(1)
        self._skew = 0.0
        self._down_until = 0.0
        self._process: Process | None = None
        self._pending: set[asyncio.Future[Any]] = set()
        self.start()

    @property
    def up(self) -> bool:
        return self._process is not None

    def start(self) -> None:
        """Boot the host. Does nothing if it is already running."""
        if self._process is not None:
            return
        loop = self._sim.loop
        process = Process(self.name, next(self._pids), self._sim.seed, self._skew)
        self._process = process
        self._sim.network.attach(self.name, process)
        self._sim.trace.add(loop.time(), "start", self.name)
        if self._boot is not None:
            self._launch(process, self._main(process, self._boot), "main")

    async def _main(self, process: Process, boot: Boot) -> None:
        try:
            await boot(self)
        except asyncio.CancelledError:
            raise
        except Failure as failure:
            self._sim.loop.fail(failure)
        except Exception as error:
            crash = ProcessCrashed(
                f"{self.name} crashed: {type(error).__name__}: {error}",
                f"crash:{self.name.rstrip('0123456789')}:{type(error).__name__}",
            )
            crash.__cause__ = error
            self._sim.loop.fail(crash)

    def _launch(self, process: Process, coro: Coroutine[Any, Any, Any], name: str) -> asyncio.Task[Any]:
        loop = self._sim.loop
        return loop.create_task(coro, name=f"{self.name}:{name}", context=loop.context_for(process))

    async def run(self, coro: Coroutine[Any, Any, Any]) -> Any:
        """Run a coroutine on this host and wait for its result.

        Raises :class:`ProcessKilled` if the host goes down first.
        """
        if self._process is None:
            coro.close()
            raise ProcessKilled(f"{self.name} is down")
        task = self._launch(self._process, coro, "run")
        outcome: asyncio.Future[Any] = self._sim.loop.create_future()
        self._pending.add(outcome)

        def finished(done: asyncio.Task[Any]) -> None:
            if outcome.done():
                return
            if done.cancelled():
                outcome.cancel()
            elif (error := done.exception()) is not None:
                outcome.set_exception(error)
            else:
                outcome.set_result(done.result())

        task.add_done_callback(finished)
        try:
            return await outcome
        finally:
            self._pending.discard(outcome)
            if not task.done() and outcome.cancelled():
                task.cancel()

    def kill(self) -> None:
        """``kill -9``: the process vanishes, the kernel and its page cache do not."""
        self._stop("kill", silent=False)

    def lose_power(self) -> None:
        """Everything that was not synced to disk is at risk, and peers hear nothing."""
        if self._stop("power", silent=True):
            lost = self.disk.lose_power()
            if lost:
                self._sim.trace.add(
                    self._sim.loop.time(), "disk", self.name, f"lost {lost} unsynced operations"
                )

    def _stop(self, kind: str, *, silent: bool) -> bool:
        process = self._process
        if process is None:
            return False
        self._sim.trace.add(self._sim.loop.time(), kind, self.name)
        self._process = None
        process.alive = False
        self.disk.detach_process()
        self._sim.loop.forget_process(process)
        self._sim.network.attach(self.name, None)
        self._sim.network.process_died(process, silent=silent)
        for outcome in list(self._pending):
            if not outcome.done():
                outcome.set_exception(ProcessKilled(f"{self.name} went down"))
        return True

    def pause(self) -> Process | None:
        if self._process is not None:
            self._process.paused = True
            self._sim.trace.add(self._sim.loop.time(), "pause", self.name)
        return self._process

    def shift_clock(self, seconds: float) -> None:
        self._skew += seconds
        if self._process is not None:
            self._process.clock_skew = self._skew


class Simulation:
    """Passed to every scenario. Use it to build the world and to state what must hold."""

    def __init__(
        self,
        seed: int,
        plan: Iterable[Fault] = (),
        *,
        network: NetworkConfig | None = None,
        calm: bool = False,
        time_limit: float = 3600.0,
        max_steps: int = 5_000_000,
    ) -> None:
        self.seed = seed
        self.plan = sorted(plan, key=lambda f: f.at)
        self.trace = Trace()
        # AbstractEventLoop marks every method abstract; the ones missing here make no
        # sense in a simulation (signals, subprocesses, raw sockets).
        self.loop = SimLoop(  # type: ignore[abstract]
            seed, self.trace, fifo=calm, time_limit=time_limit, max_steps=max_steps
        )
        config = network or NetworkConfig()
        self.network = Network(self.loop, seed, config.calm() if calm else config)
        self.loop.network = self.network
        self.network.attach(self.loop.kernel.host, self.loop.kernel)
        self.hosts: dict[str, Host] = {}
        self.history = History(self)
        self.random = stream(seed, "scenario")
        self._invariants: list[tuple[str, Callable[[], object]]] = []

    # -- building the world ------------------------------------------------

    def add_host(self, name: str, boot: Boot | None = None) -> Host:
        """Add a machine and start ``boot(host)`` on it, now and after every restart.

        Without ``boot`` the host is empty, which suits clients driven with
        :meth:`Host.run`.
        """
        if name in self.hosts or name == self.loop.kernel.host:
            raise SimulationError(f"host {name!r} already exists")
        host = self.hosts[name] = Host(self, name, boot)
        return host

    @property
    def now(self) -> float:
        return self.loop.time()

    def note(self, text: str) -> None:
        """Put a remark on the timeline."""
        process = current_process.get() or self.loop.kernel
        self.trace.add(self.now, "note", process.host, text)

    # -- properties --------------------------------------------------------

    def always(self, name: str, check: Callable[[], object]) -> None:
        """Evaluate ``check`` after every event.

        It fails by raising ``AssertionError`` or by returning ``False``.
        """
        self._invariants.append((name, check))
        self.loop.after_step = self._check_invariants

    def _check_invariants(self) -> None:
        for name, check in self._invariants:
            try:
                holds = check()
            except AssertionError as error:
                raise InvariantViolation(name, str(error)) from None
            if holds is False:
                raise InvariantViolation(name)

    async def eventually(
        self, name: str, check: Callable[[], object], *, within: float, interval: float = 0.05
    ) -> None:
        """Wait until ``check`` returns something truthy, or fail after ``within`` seconds."""
        deadline = self.now + within
        while not check():
            if self.now >= deadline:
                raise InvariantViolation(name, f"not true within {within:g}s")
            await asyncio.sleep(interval)

    # -- faults ------------------------------------------------------------

    def schedule_faults(self) -> None:
        for fault in self.plan:
            unknown = {*fault.hosts, *fault.others} - set(self.hosts)
            if unknown:
                raise SimulationError(f"fault plan names unknown hosts: {sorted(unknown)}")
            self.network.in_kernel(max(0.0, fault.at - self.now), self._inject, fault)

    def _inject(self, fault: Fault) -> None:
        later = self.network.in_kernel
        if fault.kind in ("partition", "oneway"):
            pairs = {(a, b) for a in fault.hosts for b in fault.others}
            if fault.kind == "partition":
                pairs |= {(b, a) for a, b in pairs}
            token = self.network.block(frozenset(pairs))
            for name in fault.hosts:
                self.trace.add(self.now, fault.kind, name, f"cut off from {', '.join(fault.others)}")
            later(fault.duration, self._heal, fault, token)
            return
        for name in fault.hosts:
            host = self.hosts[name]
            if fault.kind in ("kill", "power"):
                host._down_until = max(host._down_until, self.now + fault.duration)
                if fault.kind == "kill":
                    host.kill()
                else:
                    host.lose_power()
                later(fault.duration, self._restart, host)
            elif fault.kind == "pause":
                process = host.pause()
                if process is not None:
                    later(fault.duration, self._resume, name, process)
            elif fault.kind == "slow":
                self.trace.add(self.now, "slow", name, f"+{fault.amount:g}s on every link")
                token = self.network.slow_down(name, fault.amount)
                later(fault.duration, self._speed_up, name, token)
            elif fault.kind == "clock":
                self.trace.add(self.now, "clock", name, f"jumps {fault.amount:+g}s")
                host.shift_clock(fault.amount)

    def _heal(self, fault: Fault, token: int) -> None:
        self.network.unblock(token)
        for name in fault.hosts:
            self.trace.add(self.now, "heal", name)

    def _restart(self, host: Host) -> None:
        if self.now >= host._down_until:
            host.start()

    def _resume(self, name: str, process: Process) -> None:
        process.paused = False
        if process.alive:
            self.trace.add(self.now, "resume", name)

    def _speed_up(self, name: str, token: int) -> None:
        self.network.restore_speed(token)
        self.trace.add(self.now, "fast", name)

    async def faults_over(self, settle: float = 0.0) -> None:
        """Sleep until the last fault has ended, plus ``settle`` seconds."""
        end = max((f.at + f.duration for f in self.plan), default=0.0)
        await asyncio.sleep(max(0.0, end - self.now) + settle)
