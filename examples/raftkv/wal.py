"""Raft's persistent state, kept as an append-only log of checksummed records.

Each record is the payload length (4 bytes), a CRC-32 of the payload (4 bytes) and
then the payload as JSON. On recovery I stop at the first record that doesn't check
out. That's safe, because only unsynced records can be damaged and we never
promised those to anyone.
"""

from __future__ import annotations

import json
import struct
import zlib
from dataclasses import dataclass
from typing import Any

from simquake import Filesystem

_HEADER = struct.Struct(">II")


@dataclass(frozen=True, slots=True)
class Entry:
    term: int
    command: dict[str, Any]


class WriteAheadLog:
    def __init__(self, fs: Filesystem, path: str = "raft.wal") -> None:
        self.term = 0
        self.vote: str | None = None
        self.entries: list[Entry] = []
        created = not fs.exists(path)
        self._file = fs.open(path, create=True)
        if created:
            self._file.fsync()
            fs.sync_directory()
        self._recover()

    def _recover(self) -> None:
        data = self._file.read()
        offset = 0
        while offset + _HEADER.size <= len(data):
            size, checksum = _HEADER.unpack_from(data, offset)
            payload = data[offset + _HEADER.size : offset + _HEADER.size + size]
            # Easy to miss: a run of zeroes parses as an empty payload with a valid
            # checksum, so I have to reject it explicitly.
            if size == 0 or len(payload) < size or zlib.crc32(payload) != checksum:
                break
            self._replay(json.loads(payload))
            offset += _HEADER.size + size
        self._file.truncate(offset)
        self._file.fsync()
        self._file.seek(offset)

    def _replay(self, record: list[Any]) -> None:
        match record:
            case ["state", term, vote]:
                self.term, self.vote = term, vote
            case ["entry", term, command]:
                self.entries.append(Entry(term, command))
            case ["truncate", length]:
                del self.entries[length:]

    def _append(self, record: list[Any]) -> None:
        payload = json.dumps(record, separators=(",", ":")).encode()
        self._file.write(_HEADER.pack(len(payload), zlib.crc32(payload)) + payload)

    def set_state(self, term: int, vote: str | None) -> None:
        self.term, self.vote = term, vote
        self._append(["state", term, vote])

    def append(self, entry: Entry) -> None:
        self.entries.append(entry)
        self._append(["entry", entry.term, entry.command])

    def truncate(self, length: int) -> None:
        """Keep only the first ``length`` entries."""
        del self.entries[length:]
        self._append(["truncate", length])

    def sync(self) -> None:
        self._file.fsync()
