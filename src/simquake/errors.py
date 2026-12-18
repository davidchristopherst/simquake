"""Exceptions the simulator can raise.

I split these in two. Anything that derives from :class:`Failure` means the system
being tested misbehaved. Everything else means simquake itself was used wrongly.
"""

from __future__ import annotations


class SimulationError(Exception):
    """The simulator was used incorrectly, or hit something it cannot simulate."""


class ProcessKilled(Exception):
    """Work started with ``Host.run`` was lost because its host went down."""


class Failure(Exception):
    """A property of the system under test was violated.

    ``signature`` identifies the *kind* of failure. The shrinker only accepts a
    smaller schedule if it still fails with the same signature, so that it does
    not wander from the bug you found to a different one.
    """

    def __init__(self, message: str, signature: str | None = None) -> None:
        super().__init__(message)
        self.signature = signature or type(self).__name__


class InvariantViolation(Failure):
    def __init__(self, name: str, detail: str = "") -> None:
        super().__init__(f"invariant {name!r} violated" + (f": {detail}" if detail else ""))
        self.signature = f"invariant:{name}"


class NotLinearizable(Failure):
    pass


class Deadlock(Failure):
    """Nothing is runnable and no timer is pending, but the scenario has not finished."""


class TimeLimitExceeded(Failure):
    """The scenario used more virtual time than it was allowed."""


class Livelock(Failure):
    """Too many events ran without the scenario finishing."""


class ProcessCrashed(Failure):
    """A host's main coroutine ended with an unhandled exception."""
