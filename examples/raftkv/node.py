"""A Raft server (Ongaro and Ousterhout, 2014) that replicates a key-value store.

I've implemented leader election, log replication, crash recovery and client
sessions, so a retried command is only applied once. Reads go through the log,
which is slower but much easier to get right. I left out snapshots and membership
changes.

``bugs`` turns on mistakes I planted on purpose. They're the kind of thing that is
easy to get wrong in a real implementation, and they let me check that the
simulator actually finds problems. See ``BUGS`` for the list.
"""

from __future__ import annotations

import asyncio
import logging
import random
from collections.abc import Callable, Collection
from typing import Any

from simquake import Filesystem

from .wal import Entry, WriteAheadLog
from .wire import Address, Connection, Message, read_message, write_message

log = logging.getLogger("raftkv")

BUGS = {
    "stale-read": "the leader answers reads from memory without checking that it still leads",
    "vote-no-fsync": "a vote is sent before it is durable, so a crash allows a second one",
    "ack-no-fsync": "followers acknowledge entries before they are durable",
    "no-sessions": "a retried command is applied again",
    "ignore-log-in-vote": "votes are granted to candidates whose log is behind",
    "blind-truncate": "a follower drops everything after the previous entry, even if it matches",
}

HEARTBEAT = 0.05
ELECTION_TIMEOUT = (0.3, 0.6)
RPC_TIMEOUT = 0.25
BATCH = 64

ApplyHook = Callable[[int, Entry], None]


class RaftNode:
    def __init__(
        self,
        name: str,
        cluster: dict[str, Address],
        fs: Filesystem,
        *,
        bugs: Collection[str] = (),
        on_apply: ApplyHook | None = None,
    ) -> None:
        unknown = set(bugs) - set(BUGS)
        if unknown:
            raise ValueError(f"unknown bugs: {sorted(unknown)}")
        self.name = name
        self.address = cluster[name]
        self.peers = {peer: address for peer, address in cluster.items() if peer != name}
        self.majority = len(cluster) // 2 + 1
        self.bugs = frozenset(bugs)
        self.wal = WriteAheadLog(fs)
        self.role = "follower"
        self.leader: str | None = None
        self.commit_index = 0
        self.applied_index = 0
        self.data: dict[str, Any] = {}
        # client -> (sequence number of its last command, the result it got)
        self.sessions: dict[str, tuple[int, Any]] = {}
        self._on_apply = on_apply
        self._waiting: dict[int, asyncio.Future[Message]] = {}
        self._next: dict[str, int] = {}
        self._match: dict[str, int] = {}
        self._wake: dict[str, asyncio.Event] = {}
        self._replicators: list[asyncio.Task[None]] = []
        self._election_at = 0.0
        self._clients: set[asyncio.StreamWriter] = set()

    @property
    def term(self) -> int:
        return self.wal.term

    @property
    def last_index(self) -> int:
        return len(self.wal.entries)

    def _term_at(self, index: int) -> int:
        return self.wal.entries[index - 1].term if index else 0

    # -- running -----------------------------------------------------------

    async def run(self) -> None:
        log.info("recovered term %d with %d entries", self.term, self.last_index)
        self._postpone_election()
        server = await asyncio.start_server(self._serve, "0.0.0.0", self.address[1])
        try:
            while True:
                now = asyncio.get_running_loop().time()
                if self.role == "leader":
                    self._postpone_election()
                elif now >= self._election_at:
                    await self._campaign()
                    continue
                await asyncio.sleep(self._election_at - now)
        finally:
            # Peers keep their connections open, so if I waited for them to leave,
            # shutdown would never finish.
            server.close()
            for task in self._replicators:
                task.cancel()
            for writer in self._clients:
                writer.transport.abort()

    async def _serve(self, reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        handlers = {"vote": self._on_vote, "append": self._on_append}
        self._clients.add(writer)
        try:
            while True:
                request = await read_message(reader)
                if request["type"] == "command":
                    response = await self._on_command(request)
                else:
                    response = handlers[request["type"]](request)
                write_message(writer, response)
                await writer.drain()
        except (OSError, asyncio.IncompleteReadError):
            pass  # the other side went away
        finally:
            self._clients.discard(writer)
            writer.close()

    # -- elections ---------------------------------------------------------

    def _postpone_election(self) -> None:
        self._election_at = asyncio.get_running_loop().time() + random.uniform(*ELECTION_TIMEOUT)

    def _follow(self, term: int) -> None:
        """Become a follower, adopting ``term`` if it is newer."""
        if term > self.term:
            self.wal.set_state(term, None)
            self.wal.sync()
            self.leader = None
        if self.role == "leader":
            log.info("steps down in term %d", self.term)
            for task in self._replicators:
                task.cancel()
            self._replicators.clear()
            self._postpone_election()
            for waiter in self._waiting.values():
                if not waiter.done():
                    waiter.set_result({"error": "leadership lost"})
            self._waiting.clear()
        self.role = "follower"

    async def _campaign(self) -> None:
        self.role, self.leader = "candidate", None
        self.wal.set_state(self.term + 1, self.name)
        self.wal.sync()
        self._postpone_election()
        term = self.term
        log.info("campaigns in term %d", term)
        request = {
            "type": "vote",
            "term": term,
            "candidate": self.name,
            "last_index": self.last_index,
            "last_term": self._term_at(self.last_index),
        }
        votes = 1
        pending = {asyncio.ensure_future(self._request_vote(a, request)) for a in self.peers.values()}
        try:
            while votes < self.majority and pending:
                remaining = self._election_at - asyncio.get_running_loop().time()
                done, pending = await asyncio.wait(
                    pending, timeout=max(0.0, remaining), return_when=asyncio.FIRST_COMPLETED
                )
                if not done:
                    return
                for response in (task.result() for task in done):
                    if response is None:
                        continue
                    if response["term"] > self.term:
                        self._follow(response["term"])
                    votes += response["granted"]
                if self.role != "candidate" or self.term != term:
                    return
        finally:
            for task in pending:
                task.cancel()
        if votes >= self.majority:
            self._lead()
        else:
            await asyncio.sleep(max(0.0, self._election_at - asyncio.get_running_loop().time()))

    async def _request_vote(self, address: Address, request: Message) -> Message | None:
        connection = Connection(address)
        try:
            return await connection.call(request, RPC_TIMEOUT)
        except OSError:
            return None
        finally:
            connection.close()

    def _on_vote(self, request: Message) -> Message:
        if request["term"] > self.term:
            self._follow(request["term"])
        up_to_date = (request["last_term"], request["last_index"]) >= (
            self._term_at(self.last_index),
            self.last_index,
        )
        granted = (
            request["term"] == self.term
            and self.wal.vote in (None, request["candidate"])
            and (up_to_date or "ignore-log-in-vote" in self.bugs)
        )
        if granted and self.wal.vote is None:
            self.wal.set_state(self.term, request["candidate"])
            if "vote-no-fsync" not in self.bugs:
                self.wal.sync()
            self._postpone_election()
        return {"term": self.term, "granted": granted}

    # -- replication, leader side ------------------------------------------

    def _lead(self) -> None:
        log.info("leads term %d", self.term)
        self.role, self.leader = "leader", self.name
        self._next = dict.fromkeys(self.peers, self.last_index + 1)
        self._match = dict.fromkeys(self.peers, 0)
        self._wake = {peer: asyncio.Event() for peer in self.peers}
        # Entries from earlier terms can only be committed along with one from
        # this term, so create one now instead of waiting for a client.
        self._propose({"op": "noop"})
        self._replicators = [
            asyncio.create_task(self._replicate(peer, address, self.term))
            for peer, address in self.peers.items()
        ]

    def _propose(self, command: Message) -> int:
        self.wal.append(Entry(self.term, command))
        self.wal.sync()
        for event in self._wake.values():
            event.set()
        self._advance_commit()
        return self.last_index

    async def _replicate(self, peer: str, address: Address, term: int) -> None:
        connection = Connection(address)
        wake = self._wake[peer]
        try:
            while True:
                wake.clear()
                previous = self._next[peer] - 1
                entries = self.wal.entries[previous : previous + BATCH]
                request = {
                    "type": "append",
                    "term": term,
                    "leader": self.name,
                    "previous_index": previous,
                    "previous_term": self._term_at(previous),
                    "entries": [[e.term, e.command] for e in entries],
                    "commit": self.commit_index,
                }
                try:
                    response = await connection.call(request, RPC_TIMEOUT)
                except OSError:
                    await asyncio.sleep(HEARTBEAT)
                    continue
                if response["term"] > self.term:
                    self._follow(response["term"])
                    return
                if response["success"]:
                    self._match[peer] = max(self._match[peer], previous + len(entries))
                    self._next[peer] = self._match[peer] + 1
                    self._advance_commit()
                else:
                    self._next[peer] = max(1, min(previous, response["last_index"] + 1))
                    continue
                if self._next[peer] <= self.last_index:
                    continue
                try:
                    async with asyncio.timeout(HEARTBEAT):
                        await wake.wait()
                except TimeoutError:
                    pass
        finally:
            connection.close()

    def _advance_commit(self) -> None:
        stored = sorted([self.last_index, *self._match.values()], reverse=True)
        candidate = stored[self.majority - 1]
        if candidate > self.commit_index and self._term_at(candidate) == self.term:
            self.commit_index = candidate
            self._apply_committed()

    # -- replication, follower side ----------------------------------------

    def _on_append(self, request: Message) -> Message:
        if request["term"] < self.term:
            return {"term": self.term, "success": False, "last_index": self.last_index}
        if request["term"] > self.term or self.role != "follower":
            self._follow(request["term"])
        self.leader = request["leader"]
        self._postpone_election()

        previous = request["previous_index"]
        if previous > self.last_index or self._term_at(previous) != request["previous_term"]:
            last = min(self.last_index, previous - 1)
            return {"term": self.term, "success": False, "last_index": last}

        if "blind-truncate" in self.bugs and previous < self.last_index:
            self.wal.truncate(previous)
        changed = False
        for index, (term, command) in enumerate(request["entries"], previous + 1):
            if index <= self.last_index:
                if self._term_at(index) == term:
                    continue
                self.wal.truncate(index - 1)
            self.wal.append(Entry(term, command))
            changed = True
        if changed and "ack-no-fsync" not in self.bugs:
            self.wal.sync()

        known = previous + len(request["entries"])
        if request["commit"] > self.commit_index:
            self.commit_index = max(self.commit_index, min(request["commit"], known))
            self._apply_committed()
        return {"term": self.term, "success": True, "last_index": self.last_index}

    # -- state machine -----------------------------------------------------

    async def _on_command(self, request: Message) -> Message:
        if self.role != "leader":
            return {"error": "not leader", "leader": self.leader}
        command = request["command"]
        if command["op"] == "get" and "stale-read" in self.bugs:
            return {"result": self.data.get(command["key"])}
        waiter: asyncio.Future[Message] = asyncio.get_running_loop().create_future()
        # Register before proposing: a single-node cluster commits immediately.
        self._waiting[self.last_index + 1] = waiter
        self._propose(command)
        return await waiter

    def _apply_committed(self) -> None:
        while self.applied_index < self.commit_index:
            self.applied_index += 1
            entry = self.wal.entries[self.applied_index - 1]
            if self._on_apply is not None:
                self._on_apply(self.applied_index, entry)
            result = self._apply(entry.command)
            waiter = self._waiting.pop(self.applied_index, None)
            if waiter is not None and not waiter.done():
                waiter.set_result({"result": result})

    def _apply(self, command: Message) -> Any:
        if command["op"] == "noop":
            return None
        client, sequence = command["client"], command["sequence"]
        last, result = self.sessions.get(client, (0, None))
        if sequence <= last and "no-sessions" not in self.bugs:
            return result
        result = self._execute(command)
        self.sessions[client] = (sequence, result)
        return result

    def _execute(self, command: Message) -> Any:
        key = command["key"]
        match command["op"]:
            case "get":
                return self.data.get(key)
            case "put":
                self.data[key] = command["value"]
                return True
            case "cas":
                if self.data.get(key) != command["old"]:
                    return False
                self.data[key] = command["value"]
                return True
            case other:
                raise ValueError(f"unknown operation {other!r}")
