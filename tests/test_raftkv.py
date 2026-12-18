"""The Raft example, both in the simulator and on real sockets and files."""

import asyncio
import contextlib
import socket

import pytest

from raftkv.client import Client
from raftkv.node import BUGS, RaftNode
from raftkv.scenarios import raft
from simquake import LocalFilesystem, check


def test_correct_implementation_survives():
    assert check(raft, range(60)).runs == 60


def test_runs_are_deterministic():
    for seed in range(5):
        assert raft.run(seed).digest == raft.run(seed).digest


@pytest.mark.parametrize("bug", BUGS)
def test_every_planted_bug_is_found(bug):
    assert any(not raft.run(seed, bug=bug).ok for seed in range(400))


def free_port():
    with socket.socket() as probe:
        probe.bind(("127.0.0.1", 0))
        return probe.getsockname()[1]


def test_the_same_code_runs_on_a_real_network(tmp_path):
    cluster = {name: ("127.0.0.1", free_port()) for name in ("n1", "n2", "n3")}

    def start(name):
        node = RaftNode(name, cluster, LocalFilesystem(tmp_path / name))
        return node, asyncio.ensure_future(node.run())

    async def stop(task):
        task.cancel()
        with contextlib.suppress(asyncio.CancelledError):
            await task

    async def main():
        running = {name: start(name) for name in cluster}
        client = Client("test", cluster)
        assert await client.put("k", 1, timeout=10)
        assert await client.cas("k", 1, 2)
        assert not await client.cas("k", 1, 3)

        # Take the leader down. The others carry on, and it catches up later.
        leader = next(name for name, (node, _) in running.items() if node.role == "leader")
        await stop(running.pop(leader)[1])
        assert await client.get("k", timeout=10) == 2
        assert await client.put("k", 4, timeout=10)
        running[leader] = start(leader)
        node = running[leader][0]
        async with asyncio.timeout(10):
            while node.data.get("k") != 4:
                await asyncio.sleep(0.05)
        client.close()
        for _, task in running.values():
            await stop(task)

    asyncio.run(main())
