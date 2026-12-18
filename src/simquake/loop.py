"""An asyncio event loop with a virtual clock and a scheduler driven by the seed.

I stuck to two rules here:

* Inside one process, callbacks run in FIFO order. asyncio documents that guarantee
  and real programs depend on it. If I shuffled them, simquake would report bugs
  that can't happen in practice.
* Between processes there's no such guarantee, because they're separate machines.
  When more than one has work to do, the seed decides who goes first.

Time only moves when nobody has anything left to run, and then it jumps straight to
the next timer. That's why an hour of idle heartbeats costs next to nothing.
"""

from __future__ import annotations

import asyncio
import heapq
import itertools
import sys
from asyncio import events
from collections import deque
from collections.abc import Callable, Coroutine
from contextvars import Context, copy_context
from typing import TYPE_CHECKING, Any

from .errors import Deadlock, Failure, Livelock, SimulationError, TimeLimitExceeded
from .process import Process, current_process
from .rng import stream
from .trace import Trace

if TYPE_CHECKING:
    from .network import Network


class SimLoop(asyncio.AbstractEventLoop):
    def __init__(
        self,
        seed: int,
        trace: Trace,
        *,
        fifo: bool = False,
        max_steps: int = 5_000_000,
        time_limit: float = 3600.0,
    ) -> None:
        self.kernel = Process("driver", 0, seed)
        self.trace = trace
        self.network: Network | None = None
        self.steps = 0
        self.after_step: Callable[[], None] | None = None
        self._now = 0.0
        self._rng = stream(seed, "scheduler")
        self._executor_rng = stream(seed, "executor")
        self._fifo = fifo
        self._max_steps = max_steps
        self._time_limit = time_limit
        self._ready: dict[Process, deque[events.Handle]] = {}
        self._timers: list[tuple[float, int, events.TimerHandle, Process]] = []
        self._sequence = itertools.count()
        self._tasks: list[asyncio.Task[Any]] = []
        self._task_prune_at = 1024
        self._running = False
        self._closed = False
        self._fatal: BaseException | None = None

    # -- scheduling --------------------------------------------------------

    def time(self) -> float:
        return self._now

    def _owner(self, context: Context | None) -> Process:
        owner = current_process.get() if context is None else context.get(current_process)
        return owner or self.kernel

    def call_soon(  # type: ignore[override]
        self, callback: Callable[..., object], *args: Any, context: Context | None = None
    ) -> events.Handle:
        handle = events.Handle(callback, args, self, context)
        self._enqueue(self._owner(context), handle)
        return handle

    # There's only one thread, so I don't need anything special here.
    call_soon_threadsafe = call_soon  # type: ignore[assignment]

    def call_later(  # type: ignore[override]
        self, delay: float, callback: Callable[..., object], *args: Any, context: Context | None = None
    ) -> events.TimerHandle:
        return self.call_at(self._now + delay, callback, *args, context=context)

    def call_at(  # type: ignore[override]
        self, when: float, callback: Callable[..., object], *args: Any, context: Context | None = None
    ) -> events.TimerHandle:
        handle = events.TimerHandle(when, callback, args, self, context)
        owner = self._owner(context)
        if self._closed or not owner.alive:
            handle.cancel()
        else:
            heapq.heappush(self._timers, (when, next(self._sequence), handle, owner))
        return handle

    def _enqueue(self, owner: Process, handle: events.Handle) -> None:
        if self._closed or not owner.alive:
            handle.cancel()
            return
        queue = self._ready.get(owner)
        if queue is None:
            queue = self._ready[owner] = deque()
        queue.append(handle)

    def _timer_handle_cancelled(self, handle: events.TimerHandle) -> None:
        """Required by TimerHandle.cancel(); cancelled timers are skipped when popped."""

    def _release_timers(self) -> None:
        while self._timers and self._timers[0][0] <= self._now:
            _, _, handle, owner = heapq.heappop(self._timers)
            if not handle.cancelled():
                self._enqueue(owner, handle)

    def _advance_clock(self) -> None:
        while self._timers and (self._timers[0][2].cancelled() or not self._timers[0][3].alive):
            heapq.heappop(self._timers)
        if not self._timers:
            raise Deadlock("no process can run and no timer is pending")
        when = self._timers[0][0]
        if when > self._time_limit:
            raise TimeLimitExceeded(f"scenario still running after {self._time_limit:g}s of virtual time")
        self._now = max(self._now, when)

    def _step(self) -> None:
        self._release_timers()
        runnable = [p for p in self._ready if not p.paused]
        while not runnable:
            self._advance_clock()
            self._release_timers()
            runnable = [p for p in self._ready if not p.paused]
        process = runnable[0]
        if len(runnable) > 1 and not self._fifo:
            process = runnable[self._rng.randrange(len(runnable))]
        queue = self._ready[process]
        handle = queue.popleft()
        if not queue:
            del self._ready[process]
        elif self._fifo:
            # Round robin, so one busy process cannot starve the others.
            self._ready[process] = self._ready.pop(process)
        if handle.cancelled():
            return
        self.steps += 1
        if self.steps > self._max_steps:
            raise Livelock(f"gave up after {self._max_steps} events at t={self._now:.3f}s")
        self.trace.mix(self._now, process.host)
        handle._run()
        if self._fatal is not None:
            raise self._fatal
        if self.after_step is not None:
            self.after_step()

    def fail(self, error: BaseException) -> None:
        """Abort the run with ``error`` once the current callback returns."""
        if self._fatal is None:
            self._fatal = error

    def misuse(self, message: str) -> SimulationError:
        """Build an error that ends the run even if the application catches it."""
        error = SimulationError(message)
        self.fail(error)
        return error

    def forget_process(self, process: Process) -> None:
        self._ready.pop(process, None)

    def context_for(self, process: Process) -> Context:
        context = copy_context()
        context.run(current_process.set, process)
        return context

    # -- running -----------------------------------------------------------

    def run_until_complete(self, future: Any) -> Any:
        if self._running:
            raise SimulationError("the simulated loop is already running")
        previous = events._get_running_loop()
        hooks = sys.get_asyncgen_hooks()
        events._set_running_loop(None)
        events._set_running_loop(self)
        sys.set_asyncgen_hooks(finalizer=self._finalize_asyncgen)
        self._running = True
        try:
            main = asyncio.ensure_future(future, loop=self)
            while not main.done():
                self._step()
            result = main.result()
            self._report_lost_errors()
            return result
        finally:
            self._dispose()
            self._running = False
            sys.set_asyncgen_hooks(*hooks)
            events._set_running_loop(previous)

    def _report_lost_errors(self) -> None:
        """Do what asyncio does when a failed task is collected without anyone looking at it."""
        for task in self._tasks:
            if task.done() and not task.cancelled() and task._log_traceback:
                message = "Task exception was never retrieved"
                self.call_exception_handler({"message": message, "exception": task.exception()})
        if self._fatal is not None:
            raise self._fatal

    def _finalize_asyncgen(self, agen: Any) -> None:
        if not self._closed:
            self.create_task(agen.aclose())

    def _dispose(self) -> None:
        """Unwind unfinished coroutines without letting them affect anything.

        Killed processes must not run their ``finally`` blocks while the
        simulation is live: a real ``kill -9`` does not. Their coroutines are
        kept referenced until here, where the loop is closed and any side effect
        they attempt is discarded.
        """
        self._closed = True
        self._ready.clear()
        self._timers.clear()
        for task in self._tasks:
            if task.done():
                if not task.cancelled():
                    task.exception()  # mark as retrieved
                continue
            task._log_destroy_pending = False  # type: ignore[attr-defined]
            coro = task.get_coro()
            try:
                coro.close()  # type: ignore[union-attr]
            except BaseException:
                pass
        self._tasks.clear()

    def run_forever(self) -> None:
        raise SimulationError("run_forever is not supported; start the program as a host instead")

    def stop(self) -> None:
        raise SimulationError("stop is not supported inside a simulation")

    def close(self) -> None:
        self._closed = True

    def is_running(self) -> bool:
        return self._running

    def is_closed(self) -> bool:
        return self._closed

    # -- futures and tasks -------------------------------------------------

    def create_future(self) -> asyncio.Future[Any]:
        return asyncio.Future(loop=self)

    def create_task(self, coro: Coroutine[Any, Any, Any], **kwargs: Any) -> asyncio.Task[Any]:
        task: asyncio.Task[Any] = asyncio.Task(coro, loop=self, **kwargs)
        self._tasks.append(task)
        if len(self._tasks) >= self._task_prune_at:
            self._tasks = [t for t in self._tasks if not t.done()]
            self._task_prune_at = max(1024, 2 * len(self._tasks))
        return task

    def get_task_factory(self) -> None:
        return None

    def run_in_executor(  # type: ignore[override]
        self, executor: Any, func: Callable[..., Any], *args: Any
    ) -> asyncio.Future[Any]:
        """Run ``func`` inline and deliver its result after a short random delay."""
        future = self.create_future()
        result: Any = None
        error: BaseException | None = None
        try:
            result = func(*args)
        except Exception as exc:
            error = exc

        def deliver() -> None:
            if future.done():
                return
            if error is not None:
                future.set_exception(error)
            else:
                future.set_result(result)

        self.call_later(0.0 if self._fifo else self._executor_rng.uniform(0, 0.002), deliver)
        return future

    async def shutdown_asyncgens(self) -> None:
        pass

    async def shutdown_default_executor(self, timeout: float | None = None) -> None:
        pass

    # -- errors ------------------------------------------------------------

    def get_debug(self) -> bool:
        return False

    def set_debug(self, enabled: bool) -> None:
        pass

    def default_exception_handler(self, context: dict[str, Any]) -> None:
        self.call_exception_handler(context)

    def call_exception_handler(self, context: dict[str, Any]) -> None:
        if self._closed:
            return
        error = context.get("exception")
        # asyncio reports errors nobody handles and carries on. That is right for
        # an application error, but a failed assertion must not go unnoticed.
        if isinstance(error, (AssertionError, Failure, SimulationError)):
            self.fail(error)
        detail = context.get("message", "")
        if error is not None:
            detail = f"{detail}: {type(error).__name__}: {error}"
        self.trace.add(self._now, "unhandled", (current_process.get() or self.kernel).host, detail)

    # -- networking --------------------------------------------------------

    def _net(self) -> Network:
        if self.network is None:
            raise SimulationError("this loop has no simulated network")
        return self.network

    async def create_connection(
        self, protocol_factory: Callable[[], Any], host: Any = None, port: Any = None, **kwargs: Any
    ) -> Any:
        return await self._net().connect(protocol_factory, host, port, kwargs)

    async def create_server(
        self, protocol_factory: Callable[[], Any], host: Any = None, port: Any = None, **kwargs: Any
    ) -> Any:
        return self._net().listen(protocol_factory, host, port, kwargs)

    async def create_datagram_endpoint(
        self,
        protocol_factory: Callable[[], Any],
        local_addr: Any = None,
        remote_addr: Any = None,
        **kwargs: Any,
    ) -> Any:
        return self._net().datagram_endpoint(protocol_factory, local_addr, remote_addr, kwargs)
