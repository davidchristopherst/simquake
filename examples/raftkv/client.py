"""The client. It finds the leader and keeps retrying until it gets an answer."""

from __future__ import annotations

import asyncio
import itertools
import random
from typing import Any

from .wire import Address, Connection


class Client:
    """One operation at a time. Retries reuse the sequence number, so they are safe."""

    def __init__(self, name: str, cluster: dict[str, Address], *, attempt_timeout: float = 0.5) -> None:
        self.name = name
        self._connections = {node: Connection(address) for node, address in cluster.items()}
        self._nodes = list(cluster)
        self._target = self._nodes[0]
        self._sequence = itertools.count(1)
        self._attempt_timeout = attempt_timeout

    async def get(self, key: str, timeout: float = 5.0) -> Any:
        return await self._execute({"op": "get", "key": key}, timeout)

    async def put(self, key: str, value: Any, timeout: float = 5.0) -> bool:
        return bool(await self._execute({"op": "put", "key": key, "value": value}, timeout))

    async def cas(self, key: str, old: Any, new: Any, timeout: float = 5.0) -> bool:
        return bool(await self._execute({"op": "cas", "key": key, "old": old, "value": new}, timeout))

    async def _execute(self, command: dict[str, Any], timeout: float) -> Any:
        """Raises ``TimeoutError`` if the outcome is unknown after ``timeout`` seconds."""
        command |= {"client": self.name, "sequence": next(self._sequence)}
        async with asyncio.timeout(timeout):
            while True:
                try:
                    response = await self._connections[self._target].call(
                        {"type": "command", "command": command}, self._attempt_timeout
                    )
                except OSError:
                    response = {"error": "unreachable"}
                if "error" not in response:
                    return response["result"]
                self._target = response.get("leader") or random.choice(self._nodes)
                await asyncio.sleep(random.uniform(0.01, 0.05))

    def close(self) -> None:
        for connection in self._connections.values():
            connection.close()
