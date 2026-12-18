"""A simulated network that sits underneath asyncio's transports.

You keep using ``asyncio.open_connection``, ``asyncio.start_server`` or your own
protocols. I tried to make the other end behave the way TCP does when you look at it
from user space:

* bytes arrive in order, but they can be split anywhere;
* a partition doesn't break the connection. The data waits and gets through once the
  partition heals, or the sender gets a reset if it takes too long;
* killing a process resets its connections, but a host that loses power just goes
  quiet;
* writers feel backpressure when the other side stops reading.
"""

from __future__ import annotations

import asyncio
import errno
import itertools
from collections import deque
from collections.abc import Callable
from contextvars import Context
from dataclasses import dataclass, replace
from typing import TYPE_CHECKING, Any

from .process import Process, current_process
from .rng import stream

if TYPE_CHECKING:
    from .loop import SimLoop

Address = tuple[str, int]

_LOCAL_NAMES = {None, "", "0.0.0.0", "::", "localhost", "127.0.0.1", "::1"}


@dataclass(frozen=True)
class NetworkConfig:
    """Times are in seconds. Latency is per segment, one way."""

    min_latency: float = 0.0005
    max_latency: float = 0.010
    slow_probability: float = 0.01
    slow_latency: float = 0.200
    split_probability: float = 0.1
    connect_timeout: float = 10.0
    reset_timeout: float = 15.0
    datagram_loss: float = 0.01
    datagram_duplication: float = 0.01
    high_water: int = 64 * 1024

    def calm(self) -> NetworkConfig:
        """The same network with every source of noise switched off."""
        return replace(
            self,
            max_latency=self.min_latency,
            slow_probability=0.0,
            split_probability=0.0,
            datagram_loss=0.0,
            datagram_duplication=0.0,
        )


class _Fin:
    pass


class _Rst:
    pass


_FIN, _RST = _Fin(), _Rst()


class Network:
    def __init__(self, loop: SimLoop, seed: int, config: NetworkConfig) -> None:
        self.loop = loop
        self.config = config
        self._seed = seed
        self._rngs: dict[tuple[str, str], Any] = {}
        self._hosts: dict[str, Process | None] = {}
        self._listeners: dict[Address, SimServer] = {}
        self._datagram: dict[Address, SimDatagramTransport] = {}
        self._ports: dict[str, itertools.count[int]] = {}
        self._endpoints: dict[Process, list[StreamTransport]] = {}
        self._blocks: dict[int, frozenset[tuple[str, str]]] = {}
        self._slowdowns: dict[int, tuple[str, float]] = {}
        self._tokens = itertools.count()
        self._stalled: list[_Pipe] = []

    # -- topology and faults -----------------------------------------------

    def attach(self, host: str, process: Process | None) -> None:
        self._hosts[host] = process
        if process is not None:
            # Segments waiting for a host that lost power can now be answered.
            self._retransmit_stalled()

    def is_up(self, host: str) -> bool:
        process = self._hosts.get(host)
        return process is not None and process.alive

    def block(self, pairs: frozenset[tuple[str, str]]) -> int:
        """Drop all traffic for these (source, destination) pairs until unblocked."""
        token = next(self._tokens)
        self._blocks[token] = pairs
        return token

    def unblock(self, token: int) -> None:
        self._blocks.pop(token, None)
        self._retransmit_stalled()

    def _retransmit_stalled(self) -> None:
        stalled, self._stalled = self._stalled, []
        for pipe in stalled:
            pipe.retransmit()

    def slow_down(self, host: str, extra_latency: float) -> int:
        token = next(self._tokens)
        self._slowdowns[token] = (host, extra_latency)
        return token

    def restore_speed(self, token: int) -> None:
        self._slowdowns.pop(token, None)

    def blocked(self, source: str, destination: str) -> bool:
        pair = (source, destination)
        return any(pair in pairs for pairs in self._blocks.values())

    def rng(self, source: str, destination: str) -> Any:
        key = (source, destination)
        if key not in self._rngs:
            self._rngs[key] = stream(self._seed, "link", source, destination)
        return self._rngs[key]

    def latency(self, source: str, destination: str) -> float:
        config = self.config
        if source == destination:
            return 0.00005
        rng = self.rng(source, destination)
        delay: float = config.min_latency
        if config.max_latency > config.min_latency:
            delay = rng.uniform(config.min_latency, config.max_latency)
        if config.slow_probability and rng.random() < config.slow_probability:
            delay += rng.uniform(0, config.slow_latency)
        for host, extra in self._slowdowns.values():
            if host in (source, destination):
                delay += extra
        return delay

    def process_died(self, process: Process, *, silent: bool) -> None:
        for address in [a for a, s in self._listeners.items() if s.process is process]:
            del self._listeners[address]
        for address in [a for a, d in self._datagram.items() if d.process is process]:
            del self._datagram[address]
        for end in self._endpoints.pop(process, []):
            end.process_died(silent=silent)

    def _reject(self, options: dict[str, Any]) -> None:
        if options.get("ssl"):
            raise self.loop.misuse("TLS is not simulated; run the program with plain connections")
        if options.get("sock") is not None:
            raise self.loop.misuse("passing an existing socket is not supported in a simulation")

    # -- helpers for transports --------------------------------------------

    def caller(self) -> Process:
        return current_process.get() or self.loop.kernel

    def resolve(self, host: Any) -> str:
        if isinstance(host, (list, tuple)):
            if len(host) != 1:
                raise self.loop.misuse("binding to several addresses at once is not supported")
            host = host[0]
        if host in _LOCAL_NAMES:
            return self.caller().host
        return str(host)

    def ephemeral_port(self, host: str) -> int:
        return next(self._ports.setdefault(host, itertools.count(49152)))

    def in_kernel(self, delay: float, callback: Callable[..., object], *args: Any) -> None:
        """Schedule network-internal work that no process owns."""
        context = self.loop.context_for(self.loop.kernel)
        self.loop.call_later(delay, callback, *args, context=context)

    def register(self, end: StreamTransport) -> None:
        self._endpoints.setdefault(end.process, []).append(end)

    def unregister(self, end: StreamTransport) -> None:
        ends = self._endpoints.get(end.process)
        if ends is not None and end in ends:
            ends.remove(end)

    def stall(self, pipe: _Pipe) -> None:
        self._stalled.append(pipe)

    # -- streams -----------------------------------------------------------

    def listen(
        self, factory: Callable[[], Any], host: Any, port: int | None, options: dict[str, Any]
    ) -> SimServer:
        self._reject(options)
        name = self.resolve(host)
        if name != self.caller().host:
            raise OSError(errno.EADDRNOTAVAIL, f"cannot bind to {name!r} on host {self.caller().host!r}")
        number = port or self.ephemeral_port(name)
        if (name, number) in self._listeners:
            raise OSError(errno.EADDRINUSE, f"address already in use: {name}:{number}")
        server = SimServer(self, (name, number), factory, self.caller())
        self._listeners[name, number] = server
        return server

    def stop_listening(self, address: Address) -> None:
        self._listeners.pop(address, None)

    async def connect(
        self, factory: Callable[[], Any], host: Any, port: int, options: dict[str, Any]
    ) -> tuple[StreamTransport, Any]:
        self._reject(options)
        source = self.caller().host
        destination = self.resolve(host)
        if destination not in self._hosts and destination != self.loop.kernel.host:
            raise OSError(errno.EHOSTUNREACH, f"unknown host {destination!r}")
        await self._handshake(source, destination)
        server = self._listeners.get((destination, port))
        if server is None:
            await asyncio.sleep(self.latency(destination, source))
            raise ConnectionRefusedError(errno.ECONNREFUSED, f"connection refused by {destination}:{port}")

        local = (source, self.ephemeral_port(source))
        client = StreamTransport(self, self.caller(), local, server.address)
        remote = StreamTransport(self, server.process, server.address, local, server)
        client.peer, remote.peer = remote, client
        remote.start(server.factory())
        try:
            await asyncio.sleep(self.latency(destination, source))
            protocol = factory()
            ready = self.loop.create_future()
            client.start(protocol, ready)
            await ready
        except BaseException:
            client.abort()
            raise
        return client, protocol

    async def _handshake(self, source: str, destination: str) -> None:
        """Get a SYN through, retransmitting with exponential backoff."""
        deadline = self.loop.time() + self.config.connect_timeout
        backoff = 1.0
        while True:
            delay = self.latency(source, destination)
            await asyncio.sleep(delay)
            up = self.is_up(destination) or destination == self.loop.kernel.host
            if up and not self.blocked(source, destination) and not self.blocked(destination, source):
                return
            remaining = deadline - self.loop.time()
            if remaining <= 0:
                raise TimeoutError(errno.ETIMEDOUT, f"connection to {destination!r} timed out")
            await asyncio.sleep(min(max(backoff - delay, 0.0), remaining))
            backoff *= 2

    # -- datagrams ---------------------------------------------------------

    def datagram_endpoint(
        self, factory: Callable[[], Any], local: Any, remote: Any, options: dict[str, Any]
    ) -> tuple[SimDatagramTransport, Any]:
        self._reject(options)
        host = self.resolve(local[0] if local else None)
        port = (local[1] if local else 0) or self.ephemeral_port(host)
        if (host, port) in self._datagram:
            raise OSError(errno.EADDRINUSE, f"address already in use: {host}:{port}")
        target = (self.resolve(remote[0]), remote[1]) if remote else None
        protocol = factory()
        transport = SimDatagramTransport(self, self.caller(), (host, port), target, protocol)
        self._datagram[host, port] = transport
        protocol.connection_made(transport)
        return transport, protocol

    def send_datagram(self, source: Address, destination: Address, data: bytes) -> None:
        rng = self.rng(source[0], destination[0])
        config = self.config
        if config.datagram_loss and rng.random() < config.datagram_loss:
            self.loop.trace.add(self.loop.time(), "net.lost", destination[0], f"{len(data)} bytes", source[0])
            return
        copies = 2 if config.datagram_duplication and rng.random() < config.datagram_duplication else 1
        for _ in range(copies):
            delay = self.latency(source[0], destination[0])
            self.in_kernel(delay, self._datagram_arrived, source, destination, data, self.loop.time())

    def _datagram_arrived(self, source: Address, destination: Address, data: bytes, sent: float) -> None:
        receiver = self._datagram.get(destination)
        if receiver is None or self.blocked(source[0], destination[0]):
            return
        self.loop.trace.add(
            self.loop.time(), "net.datagram", destination[0], f"{len(data)} bytes", source[0], sent
        )
        self.loop.call_soon(receiver.deliver, data, source, context=receiver.context)


class _Pipe:
    """One direction of a connection. Keeps segments ordered and retransmits them."""

    def __init__(self, source: StreamTransport) -> None:
        self.source = source
        self.network = source.network
        self.waiting: deque[tuple[Any, float]] = deque()
        self.last_arrival = 0.0
        self.epoch = 0
        self.stalled = False
        self.broken = False

    def send(self, item: Any) -> None:
        if self.broken:
            return
        loop = self.network.loop
        if self.stalled:
            self.waiting.append((item, loop.time()))
            return
        self._transmit(item, loop.time())

    def _transmit(self, item: Any, sent: float) -> None:
        loop = self.network.loop
        source, destination = self.source.local[0], self.source.remote[0]
        arrival = max(loop.time() + self.network.latency(source, destination), self.last_arrival)
        self.last_arrival = arrival
        self.network.in_kernel(arrival - loop.time(), self._arrived, item, sent)

    def _arrived(self, item: Any, sent: float) -> None:
        if self.broken:
            return
        source, destination = self.source.local[0], self.source.remote[0]
        peer = self.source.peer
        assert peer is not None
        unreachable = self.network.blocked(source, destination) or (
            peer.vanished and not self.network.is_up(destination)
        )
        if self.stalled or unreachable:
            self.waiting.append((item, sent))
            if not self.stalled:
                self.stalled = True
                self.network.stall(self)
                self.network.in_kernel(self.network.config.reset_timeout, self._give_up, self.epoch)
            return
        peer.receive(item, sent)

    def retransmit(self) -> None:
        self.stalled = False
        self.epoch += 1
        waiting, self.waiting = self.waiting, deque()
        for item, sent in waiting:
            self._transmit(item, sent)

    def _give_up(self, epoch: int) -> None:
        if self.stalled and epoch == self.epoch:
            self.broken = True
            self.waiting.clear()
            self.source.connection_failed(
                ConnectionResetError(errno.ETIMEDOUT, "connection timed out: no response from peer")
            )


class StreamTransport(asyncio.Transport):
    """One end of a simulated TCP connection."""

    def __init__(
        self,
        network: Network,
        process: Process,
        local: Address,
        remote: Address,
        server: SimServer | None = None,
    ) -> None:
        super().__init__(
            {
                "peername": remote,
                "sockname": local,
                "socket": _FakeSocket(local, remote),
            }
        )
        self.network = network
        self.process = process
        self.local = local
        self.remote = remote
        self.peer: StreamTransport | None = None
        self.vanished = False  # the host lost power, so nobody will answer
        self._context: Context = network.loop.context_for(process)
        self._server = server
        self._protocol: Any = None
        self._out = _Pipe(self)
        self._inbox: deque[Any] = deque()
        self._reading = True
        self._started = False
        self._closing = False
        self._lost = False
        self._fin_sent = False
        self._pumping = False
        self._unconsumed = 0
        self._writing_paused = False
        self._high = network.config.high_water
        self._low = self._high // 4
        network.register(self)
        if server is not None:
            server.attach(self)

    # -- lifecycle ---------------------------------------------------------

    def start(self, protocol: Any, ready: asyncio.Future[None] | None = None) -> None:
        self._protocol = protocol

        def made() -> None:
            if not self._lost:
                protocol.connection_made(self)
                self._started = True
                self._schedule_pump()
            if ready is not None and not ready.done():
                ready.set_result(None)

        self.network.loop.call_soon(made, context=self._context)

    def process_died(self, *, silent: bool) -> None:
        self._lost = True
        if silent:
            self.vanished = True
        else:
            self._out.send(_RST)

    def connection_failed(self, error: Exception | None) -> None:
        if self._lost:
            return
        self._lost = self._closing = True
        self._inbox.clear()
        self.network.unregister(self)
        self.network.loop.call_soon(self._report_lost, error, context=self._context)

    def _report_lost(self, error: Exception | None) -> None:
        if self._server is not None:
            self._server.detach(self)
        if self._protocol is not None:
            self._protocol.connection_lost(error)

    # -- receiving ---------------------------------------------------------

    def receive(self, item: Any, sent: float) -> None:
        loop = self.network.loop
        if item is _RST:
            loop.trace.add(loop.time(), "net.reset", self.local[0], "", self.remote[0], sent)
            self.connection_failed(ConnectionResetError(errno.ECONNRESET, "connection reset by peer"))
            return
        if self._lost:
            # The program closed its socket, or died and the host is back up.
            if item is not _FIN:
                self._out.send(_RST)
            return
        if item is not _FIN:
            loop.trace.add(loop.time(), "net.data", self.local[0], f"{len(item)} bytes", self.remote[0], sent)
        self._inbox.append(item)
        self._schedule_pump()

    def _schedule_pump(self) -> None:
        if self._inbox and self._started and self._reading and not self._pumping:
            self._pumping = True
            self.network.loop.call_soon(self._pump, context=self._context)

    def _pump(self) -> None:
        self._pumping = False
        if self._lost or not self._reading or not self._inbox:
            return
        item = self._inbox.popleft()
        if item is _FIN:
            if not self._protocol.eof_received():
                self.close()
        else:
            if self.peer is not None:
                self.peer.consumed(len(item))
            self._protocol.data_received(item)
        self._schedule_pump()

    def is_reading(self) -> bool:
        return self._reading and not self._closing

    def pause_reading(self) -> None:
        self._reading = False

    def resume_reading(self) -> None:
        self._reading = True
        self._schedule_pump()

    # -- sending -----------------------------------------------------------

    def write(self, data: bytes | bytearray | memoryview) -> None:
        if not isinstance(data, (bytes, bytearray, memoryview)):
            raise TypeError(f"data must be bytes-like, not {type(data).__name__}")
        if self._fin_sent and not self._closing:
            raise RuntimeError("Cannot call write() after write_eof()")
        payload = bytes(data)
        if not payload or self._lost or self._closing:
            return
        for segment in self._segments(payload):
            self._out.send(segment)
        self._unconsumed += len(payload)
        if self._unconsumed > self._high and not self._writing_paused:
            self._writing_paused = True
            self._protocol.pause_writing()

    def _segments(self, payload: bytes) -> list[bytes]:
        probability = self.network.config.split_probability
        if len(payload) < 2 or not probability:
            return [payload]
        rng = self.network.rng(self.local[0], self.remote[0])
        if rng.random() >= probability:
            return [payload]
        cut = rng.randrange(1, len(payload))
        return [payload[:cut], payload[cut:]]

    def consumed(self, size: int) -> None:
        self._unconsumed -= size
        if self._writing_paused and self._unconsumed <= self._low:
            self._writing_paused = False
            if not self._lost:
                self.network.loop.call_soon(self._protocol.resume_writing, context=self._context)

    def writelines(self, list_of_data: Any) -> None:
        self.write(b"".join(list_of_data))

    def can_write_eof(self) -> bool:
        return True

    def write_eof(self) -> None:
        if not (self._fin_sent or self._lost or self._closing):
            self._fin_sent = True
            self._out.send(_FIN)

    def get_write_buffer_size(self) -> int:
        return self._unconsumed

    def get_write_buffer_limits(self) -> tuple[int, int]:
        return self._low, self._high

    def set_write_buffer_limits(self, high: int | None = None, low: int | None = None) -> None:
        if high is None:
            high = self.network.config.high_water if low is None else 4 * low
        self._high = high
        self._low = high // 4 if low is None else low

    # -- closing -----------------------------------------------------------

    def is_closing(self) -> bool:
        return self._closing

    def close(self) -> None:
        if self._closing:
            return
        self._closing = True
        if not self._fin_sent:
            self._fin_sent = True
            self._out.send(_FIN)
        self.connection_failed(None)

    def abort(self) -> None:
        if not self._lost:
            self._out.send(_RST)
            self.connection_failed(None)

    def get_protocol(self) -> Any:
        return self._protocol

    def set_protocol(self, protocol: Any) -> None:
        self._protocol = protocol


class SimServer(asyncio.AbstractServer):
    def __init__(
        self, network: Network, address: Address, factory: Callable[[], Any], process: Process
    ) -> None:
        self.network = network
        self.address = address
        self.factory = factory
        self.process = process
        self._active: set[StreamTransport] = set()
        self._waiters: list[asyncio.Future[None]] = []
        self._forever: asyncio.Future[None] | None = None
        self._serving = True

    @property
    def sockets(self) -> tuple[_FakeSocket, ...]:
        return (_FakeSocket(self.address, None),) if self._serving else ()

    def attach(self, transport: StreamTransport) -> None:
        self._active.add(transport)

    def detach(self, transport: StreamTransport) -> None:
        self._active.discard(transport)
        self._wake()

    def _wake(self) -> None:
        if not self._serving and not self._active:
            for waiter in self._waiters:
                if not waiter.done():
                    waiter.set_result(None)
            self._waiters.clear()

    def get_loop(self) -> Any:
        return self.network.loop

    def is_serving(self) -> bool:
        return self._serving

    async def start_serving(self) -> None:
        pass

    async def serve_forever(self) -> None:
        if not self._serving:
            raise RuntimeError("server is closed")
        self._forever = self.network.loop.create_future()
        try:
            await self._forever
        finally:
            self._forever = None
            self.close()

    def close(self) -> None:
        if self._serving:
            self._serving = False
            self.network.stop_listening(self.address)
            if self._forever is not None and not self._forever.done():
                self._forever.cancel()
            self._wake()

    def close_clients(self) -> None:
        for transport in sorted(self._active, key=lambda t: t.remote):
            transport.close()

    def abort_clients(self) -> None:
        for transport in sorted(self._active, key=lambda t: t.remote):
            transport.abort()

    async def wait_closed(self) -> None:
        if self._serving or self._active:
            waiter = self.network.loop.create_future()
            self._waiters.append(waiter)
            await waiter


class SimDatagramTransport(asyncio.DatagramTransport):
    def __init__(
        self, network: Network, process: Process, local: Address, remote: Address | None, protocol: Any
    ) -> None:
        super().__init__({"sockname": local, "peername": remote, "socket": _FakeSocket(local, remote)})
        self.network = network
        self.process = process
        self.context = network.loop.context_for(process)
        self._local = local
        self._remote = remote
        self._protocol = protocol
        self._closing = False

    def sendto(self, data: Any, addr: Any = None) -> None:
        target = (self.network.resolve(addr[0]), addr[1]) if addr else self._remote
        if target is None:
            raise ValueError("no destination address")
        if not self._closing and self.process.alive:
            self.network.send_datagram(self._local, target, bytes(data))

    def deliver(self, data: bytes, source: Address) -> None:
        if not self._closing and (self._remote is None or self._remote == source):
            self._protocol.datagram_received(data, source)

    def is_closing(self) -> bool:
        return self._closing

    def close(self) -> None:
        if not self._closing:
            self._closing = True
            self.network._datagram.pop(self._local, None)
            self.network.loop.call_soon(self._protocol.connection_lost, None, context=self.context)

    def abort(self) -> None:
        self.close()


class _FakeSocket:
    """Just enough of a socket for code that inspects ``server.sockets``."""

    def __init__(self, local: Address, remote: Address | None) -> None:
        self._local = local
        self._remote = remote

    def getsockname(self) -> Address:
        return self._local

    def getpeername(self) -> Address:
        if self._remote is None:
            raise OSError(errno.ENOTCONN, "not connected")
        return self._remote

    def setsockopt(self, *args: Any) -> None:
        pass
