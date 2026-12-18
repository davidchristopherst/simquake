"""Records what clients saw and checks whether it was linearizable.

A history is linearizable if every operation looks like it happened at a single
instant somewhere between its call and its return. To find such an order I use the
Wing and Gong algorithm, plus Lowe's trick of remembering which (set of operations,
state) pairs have already been tried.

Timeouts are the awkward case: the operation might have happened or might not have.
I record those as *unknown*, and the checker is free to place them anywhere after
the call or leave them out completely.
"""

from __future__ import annotations

from collections.abc import Callable, Hashable, Iterable
from contextlib import contextmanager
from dataclasses import dataclass, replace
from typing import TYPE_CHECKING, Any, Protocol, TypeVar

from .errors import NotLinearizable, SimulationError
from .process import current_process

if TYPE_CHECKING:
    from collections.abc import Iterator

    from .simulation import Simulation


class _Unknown:
    def __repr__(self) -> str:
        return "?"


UNKNOWN: Any = _Unknown()


@dataclass(slots=True, eq=False)
class Operation:
    client: str
    name: str
    args: tuple[Any, ...]
    result: Any = UNKNOWN
    # Positions in the global order of calls and returns. Virtual timestamps can
    # be equal; these cannot.
    called: int = 0
    returned: float = float("inf")
    called_at: float = 0.0
    returned_at: float = float("inf")
    # Set for operations that certainly did not happen; they are ignored.
    discarded: bool = False

    def __str__(self) -> str:
        arguments = ", ".join(map(repr, self.args))
        end = f"{self.returned_at:.4f}" if self.returned != float("inf") else "?"
        return f"[{self.called_at:.4f} .. {end}] {self.client}: {self.name}({arguments}) -> {self.result!r}"


S = TypeVar("S", bound=Hashable)


class Model(Protocol[S]):
    """The sequential specification of an object."""

    def initial(self) -> S: ...

    def apply(self, state: S, operation: Operation) -> tuple[bool, S]:
        """Return whether the recorded result is possible in ``state``, and the next state.

        If the result is ``UNKNOWN``, every result is possible.
        """
        ...


class Register(Model[Hashable]):
    """A single value supporting ``get()``, ``put(v)`` and ``cas(old, new) -> bool``."""

    def __init__(self, initial: Hashable = None) -> None:
        self._initial = initial

    def initial(self) -> Hashable:
        return self._initial

    def apply(self, state: Hashable, operation: Operation) -> tuple[bool, Hashable]:
        result = operation.result
        if operation.name == "get":
            return result is UNKNOWN or result == state, state
        if operation.name == "put":
            return True, operation.args[0]
        if operation.name == "cas":
            old, new = operation.args
            matches = state == old
            return result is UNKNOWN or result == matches, new if matches else state
        raise SimulationError(f"Register does not understand operation {operation.name!r}")


class KeyValue(Register):
    """Independent registers: ``get(key)``, ``put(key, v)``, ``cas(key, old, new)``.

    Check it with ``partition=KeyValue.key`` so that every key is searched alone.
    """

    @staticmethod
    def key(operation: Operation) -> Hashable:
        key: Hashable = operation.args[0]
        return key

    def apply(self, state: Hashable, operation: Operation) -> tuple[bool, Hashable]:
        return super().apply(state, replace(operation, args=operation.args[1:]))


class History:
    def __init__(self, sim: Simulation) -> None:
        self._sim = sim
        self._position = 0
        self.operations: list[Operation] = []

    def _tick(self) -> int:
        self._position += 1
        return self._position

    @contextmanager
    def record(self, client: str, name: str, *args: Any) -> Iterator[Operation]:
        """Record one call. Set ``operation.result`` inside the block.

        If the block ends without a result, or with an exception, the outcome
        stays unknown.
        """
        operation = Operation(client, name, args, called=self._tick(), called_at=self._sim.now)
        self.operations.append(operation)
        yield operation
        if operation.result is not UNKNOWN:
            operation.returned = self._tick()
            operation.returned_at = self._sim.now
            arguments = ", ".join(map(repr, args))
            host = (current_process.get() or self._sim.loop.kernel).host
            self._sim.trace.add(
                self._sim.now,
                "op",
                host,
                f"{name}({arguments}) -> {operation.result!r}",
                sent_at=operation.called_at,
            )

    def check(
        self,
        model: Model[Any],
        *,
        partition: Callable[[Operation], Hashable] | None = None,
        max_states: int = 2_000_000,
    ) -> None:
        """Raise :class:`NotLinearizable` unless the history fits ``model``.

        ``partition`` splits the history into independent objects, for example by
        key. Checking is exponential in the worst case, so splitting matters.
        """
        groups: dict[Hashable, list[Operation]] = {}
        for operation in self.operations:
            if not operation.discarded:
                groups.setdefault(partition(operation) if partition else None, []).append(operation)
        for key, operations in groups.items():
            stuck = find_violation(model, operations, max_states=max_states)
            if stuck is not None:
                where = f" for {key!r}" if key is not None else ""
                raise NotLinearizable(f"history is not linearizable{where}\n{stuck}", "not-linearizable")


def find_violation(
    model: Model[Any], operations: Iterable[Operation], *, max_states: int = 2_000_000
) -> str | None:
    """Return ``None`` if the operations are linearizable, else an explanation."""
    ops = sorted(operations, key=lambda o: o.called)
    # Unknown reads constrain nothing.
    definite = 0
    for index, op in enumerate(ops):
        if op.result is not UNKNOWN:
            definite |= 1 << index

    state = model.initial()
    done = 0
    seen: set[tuple[int, Hashable]] = {(done, state)}
    stack: list[tuple[int, Any, list[int]]] = [(done, state, [])]
    best: list[int] = []
    best_state = state

    while stack:
        done, state, order = stack.pop()
        if done & definite == definite:
            return None
        if len(order) > len(best):
            best, best_state = order, state
        # An operation can come next only if no other pending one returned before it was called.
        horizon = min(op.returned for i, op in enumerate(ops) if not done >> i & 1)
        for index in range(len(ops) - 1, -1, -1):
            op = ops[index]
            if done >> index & 1 or op.called > horizon:
                continue
            possible, following = model.apply(state, op)
            if not possible:
                continue
            key = (done | 1 << index, following)
            if key in seen:
                continue
            seen.add(key)
            if len(seen) > max_states:
                raise SimulationError(
                    f"linearizability check gave up after {max_states} states; use a shorter history, "
                    "fewer concurrent clients, or a finer partition"
                )
            stack.append((key[0], following, [*order, index]))
    return _explain(ops, best, best_state)


def _explain(ops: list[Operation], best: list[int], state: Any) -> str:
    chosen = set(best)
    rest = [op for i, op in enumerate(ops) if i not in chosen and op.result is not UNKNOWN]
    horizon = min(op.returned for i, op in enumerate(ops) if i not in chosen)
    blocked = [op for op in rest if op.called <= horizon]
    lines = [f"  longest valid order explains {len(best)} of {len(ops)} operations, ending with:"]
    lines += [f"    {ops[i]}" for i in best[-5:]]
    lines.append(f"  which leaves the state {state!r}, where none of these could come next:")
    lines += [f"    {op}" for op in blocked[:6]]
    return "\n".join(lines)
