"""Length-prefixed JSON messages, and a connection that carries one request at a time.

Nothing clever here. I picked JSON because it's easy to read while debugging.
"""

from __future__ import annotations

import asyncio
import json
import struct
from typing import Any

Message = dict[str, Any]
Address = tuple[str, int]

_HEADER = struct.Struct(">I")


async def read_message(reader: asyncio.StreamReader) -> Message:
    (size,) = _HEADER.unpack(await reader.readexactly(_HEADER.size))
    message: Message = json.loads(await reader.readexactly(size))
    return message


def write_message(writer: asyncio.StreamWriter, message: Message) -> None:
    body = json.dumps(message, separators=(",", ":")).encode()
    writer.write(_HEADER.pack(len(body)) + body)


class Connection:
    """Request/response over one lazily opened TCP connection.

    After any failure the connection is dropped, because a late response to an
    abandoned request must never be taken for the answer to the next one.
    """

    def __init__(self, address: Address) -> None:
        self.address = address
        self._streams: tuple[asyncio.StreamReader, asyncio.StreamWriter] | None = None
        self._lock = asyncio.Lock()

    async def call(self, request: Message, timeout: float) -> Message:
        """Raises ``OSError`` (which includes ``TimeoutError``) if there is no answer."""
        async with self._lock:
            try:
                async with asyncio.timeout(timeout):
                    if self._streams is None:
                        self._streams = await asyncio.open_connection(*self.address)
                    reader, writer = self._streams
                    write_message(writer, request)
                    await writer.drain()
                    return await read_message(reader)
            except asyncio.IncompleteReadError as error:
                self.close()
                raise ConnectionResetError("connection closed by peer") from error
            except BaseException:
                self.close()
                raise

    def close(self) -> None:
        if self._streams is not None:
            self._streams[1].close()
            self._streams = None
