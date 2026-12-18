"""Files that follow the same durability rules as a real operating system.

``write`` only gets data as far as the page cache. If a process is killed nothing
is lost, because the kernel still has the data. If the host loses power, anything
that wasn't covered by ``fsync`` may or may not have reached the disk. Each write
is decided separately, and the last one can be torn in half.

I treat directory changes (create, rename, remove) as journaled: after a power loss
some prefix of them survives, and ``sync_directory`` makes them all durable. The
catch, and a classic source of bugs, is that renaming a file over another one says
nothing about whether its *contents* are on disk.

Your program gets passed a :class:`Filesystem`. Use :class:`SimDisk` in tests and
:class:`LocalFilesystem` in production.
"""

from __future__ import annotations

import errno
import os
import random
from pathlib import Path
from typing import Any, Protocol


class File(Protocol):
    def read(self, size: int = -1) -> bytes: ...
    def write(self, data: bytes) -> int: ...
    def seek(self, offset: int, whence: int = 0) -> int: ...
    def tell(self) -> int: ...
    def truncate(self, size: int) -> int: ...
    def fsync(self) -> None: ...
    def close(self) -> None: ...


class Filesystem(Protocol):
    def open(self, path: str, *, create: bool = False) -> File: ...
    def exists(self, path: str) -> bool: ...
    def replace(self, source: str, destination: str) -> None: ...
    def remove(self, path: str) -> None: ...
    def listdir(self) -> list[str]: ...
    def sync_directory(self) -> None: ...


class LocalFilesystem:
    """The same interface on a real directory."""

    def __init__(self, root: str | os.PathLike[str]) -> None:
        self._root = Path(root)
        self._root.mkdir(parents=True, exist_ok=True)

    def open(self, path: str, *, create: bool = False) -> File:
        flags = os.O_RDWR | (os.O_CREAT if create else 0)
        return _LocalFile(os.open(self._root / path, flags, 0o644))

    def exists(self, path: str) -> bool:
        return (self._root / path).exists()

    def replace(self, source: str, destination: str) -> None:
        os.replace(self._root / source, self._root / destination)

    def remove(self, path: str) -> None:
        os.remove(self._root / path)

    def listdir(self) -> list[str]:
        return sorted(os.listdir(self._root))

    def sync_directory(self) -> None:
        fd = os.open(self._root, os.O_RDONLY)
        try:
            os.fsync(fd)
        finally:
            os.close(fd)


class _LocalFile:
    def __init__(self, fd: int) -> None:
        self._raw: Any = os.fdopen(fd, "r+b", buffering=0)

    def read(self, size: int = -1) -> bytes:
        return bytes(self._raw.read(size))

    def write(self, data: bytes) -> int:
        view = memoryview(data)
        while view:
            view = view[self._raw.write(view) :]
        return len(data)

    def seek(self, offset: int, whence: int = 0) -> int:
        return int(self._raw.seek(offset, whence))

    def tell(self) -> int:
        return int(self._raw.tell())

    def truncate(self, size: int) -> int:
        return int(self._raw.truncate(size))

    def fsync(self) -> None:
        os.fsync(self._raw.fileno())

    def close(self) -> None:
        self._raw.close()


def _apply_write(content: bytearray, offset: int, data: bytes) -> None:
    if offset > len(content):
        content.extend(bytes(offset - len(content)))
    content[offset : offset + len(data)] = data


def _apply_truncate(content: bytearray, size: int) -> None:
    if size < len(content):
        del content[size:]
    else:
        content.extend(bytes(size - len(content)))


class _Inode:
    __slots__ = ("cached", "durable", "pending")

    def __init__(self) -> None:
        self.cached = bytearray()
        self.durable = bytearray()
        self.pending: list[tuple[int, bytes | None]] = []  # (offset, data) or (size, None)

    def write(self, offset: int, data: bytes) -> None:
        _apply_write(self.cached, offset, data)
        self.pending.append((offset, data))

    def truncate(self, size: int) -> None:
        _apply_truncate(self.cached, size)
        self.pending.append((size, None))

    def fsync(self) -> None:
        self.durable = bytearray(self.cached)
        self.pending.clear()

    def lose_power(self, rng: random.Random) -> int:
        lost = 0
        for index, (position, data) in enumerate(self.pending):
            if rng.random() < 0.5:
                lost += 1
                continue
            if data is None:
                _apply_truncate(self.durable, position)
                continue
            if index == len(self.pending) - 1 and len(data) > 1 and rng.random() < 0.5:
                data = data[: rng.randrange(1, len(data))]
            _apply_write(self.durable, position, data)
        self.cached = bytearray(self.durable)
        self.pending.clear()
        return lost


class SimDisk:
    """The disk of one host. It outlives the processes that use it."""

    def __init__(self, rng: random.Random) -> None:
        self._rng = rng
        self._names: dict[str, _Inode] = {}
        self._durable_names: dict[str, _Inode] = {}
        self._journal: list[dict[str, _Inode]] = []
        self._generation = 0

    def open(self, path: str, *, create: bool = False) -> File:
        inode = self._names.get(path)
        if inode is None:
            if not create:
                raise FileNotFoundError(errno.ENOENT, os.strerror(errno.ENOENT), path)
            inode = self._names[path] = _Inode()
            self._record()
        return _SimFile(self, inode)

    def exists(self, path: str) -> bool:
        return path in self._names

    def replace(self, source: str, destination: str) -> None:
        if source not in self._names:
            raise FileNotFoundError(errno.ENOENT, os.strerror(errno.ENOENT), source)
        self._names[destination] = self._names.pop(source)
        self._record()

    def remove(self, path: str) -> None:
        if path not in self._names:
            raise FileNotFoundError(errno.ENOENT, os.strerror(errno.ENOENT), path)
        del self._names[path]
        self._record()

    def listdir(self) -> list[str]:
        return sorted(self._names)

    def sync_directory(self) -> None:
        self._durable_names = dict(self._names)
        self._journal.clear()

    def _record(self) -> None:
        self._journal.append(dict(self._names))

    # -- faults ------------------------------------------------------------

    def detach_process(self) -> None:
        """Invalidate open files, because the process holding them is gone."""
        self._generation += 1

    def lose_power(self) -> int:
        """Drop unsynced state. Returns how many operations were lost."""
        survived = self._rng.randint(0, len(self._journal))
        lost = len(self._journal) - survived
        if survived:
            self._durable_names = self._journal[survived - 1]
        self._names = dict(self._durable_names)
        self._journal.clear()
        for name in sorted(self._names):
            lost += self._names[name].lose_power(self._rng)
        return lost


class _SimFile:
    def __init__(self, disk: SimDisk, inode: _Inode) -> None:
        self._disk = disk
        self._inode = inode
        self._generation = disk._generation
        self._position = 0
        self._closed = False

    def _check(self) -> None:
        if self._closed or self._generation != self._disk._generation:
            raise ValueError("I/O operation on closed file")

    def read(self, size: int = -1) -> bytes:
        self._check()
        end = len(self._inode.cached) if size < 0 else self._position + size
        data = bytes(self._inode.cached[self._position : end])
        self._position += len(data)
        return data

    def write(self, data: bytes) -> int:
        self._check()
        self._inode.write(self._position, bytes(data))
        self._position += len(data)
        return len(data)

    def seek(self, offset: int, whence: int = 0) -> int:
        self._check()
        base = {0: 0, 1: self._position, 2: len(self._inode.cached)}[whence]
        self._position = base + offset
        return self._position

    def tell(self) -> int:
        self._check()
        return self._position

    def truncate(self, size: int) -> int:
        self._check()
        self._inode.truncate(size)
        return size

    def fsync(self) -> None:
        self._check()
        self._inode.fsync()

    def close(self) -> None:
        self._closed = True
