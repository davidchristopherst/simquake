"""The record of a run: what happened, when, and on which host."""

from __future__ import annotations

import hashlib
from collections.abc import Iterator
from dataclasses import dataclass, field


@dataclass(frozen=True, slots=True)
class Event:
    time: float
    kind: str
    host: str
    detail: str = ""
    # For network events: the other endpoint, and when the message was sent.
    peer: str = ""
    sent_at: float = 0.0


@dataclass(slots=True)
class Trace:
    events: list[Event] = field(default_factory=list)
    _hash: hashlib.blake2b = field(default_factory=lambda: hashlib.blake2b(digest_size=16))

    def add(
        self, time: float, kind: str, host: str, detail: str = "", peer: str = "", sent_at: float = 0.0
    ) -> None:
        self.events.append(Event(time, kind, host, detail, peer, sent_at))
        self._hash.update(f"{time!r}|{kind}|{host}|{detail}|{peer}\n".encode("utf-8", "replace"))

    def mix(self, time: float, host: str) -> None:
        """Fold a scheduling step into the digest without storing an event."""
        self._hash.update(f"{time!r}@{host}\n".encode())

    @property
    def digest(self) -> str:
        """Two runs with equal digests made identical scheduling and network decisions."""
        return self._hash.hexdigest()

    def select(self, *kinds: str) -> Iterator[Event]:
        return (e for e in self.events if e.kind in kinds)

    def format(self, *, network: bool = False, last: int | None = None) -> str:
        events = [e for e in self.events if network or not e.kind.startswith("net.")]
        if last is not None:
            events = events[-last:]
        width = max((len(e.host) for e in events), default=0)
        lines = []
        for e in events:
            arrow = f" <- {e.peer}" if e.peer else ""
            lines.append(f"{e.time:10.4f}  {e.host:<{width}}  {e.kind}{arrow}  {e.detail}".rstrip())
        return "\n".join(lines)
