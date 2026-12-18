"""Run the store in simquake.

simquake run examples/raftkv/scenarios.py:raft
simquake run examples/raftkv/scenarios.py:raft -p bug=stale-read
"""

from __future__ import annotations

import asyncio
import sys
from pathlib import Path

if __package__ in (None, ""):  # loaded by path rather than as a package
    sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from raftkv.client import Client
from raftkv.node import RaftNode
from raftkv.wal import Entry
from raftkv.wire import Address
from simquake import FaultConfig, Host, KeyValue, ProcessKilled, Simulation, scenario

NODES = ("n1", "n2", "n3")
CLUSTER: dict[str, Address] = {name: (name, 7000) for name in NODES}
KEYS = ("x", "y")


@scenario(faults=FaultConfig(targets=NODES, stop=15.0), time_limit=120.0)
async def raft(sim: Simulation, bug: str = "", clients: int = 3, operations: int = 40) -> None:
    """Clients hammer a three-node cluster while machines crash and the network splits."""
    nodes: dict[str, RaftNode] = {}
    leaders: dict[int, str] = {}
    applied: dict[int, Entry] = {}

    conflicts: list[str] = []

    # I first had an assert in here, but this runs inside the nodes, where an exception
    # just ends one connection. So I only take notes and let an invariant fail the run.
    def on_apply(index: int, entry: Entry) -> None:
        agreed = applied.setdefault(index, entry)
        if entry != agreed:
            conflicts.append(f"index {index} was applied as both {agreed} and {entry}")

    async def boot(host: Host) -> None:
        node = RaftNode(host.name, CLUSTER, host.disk, bugs=[bug] if bug else [], on_apply=on_apply)
        nodes[host.name] = node
        await node.run()

    def one_leader_per_term() -> None:
        for name, node in nodes.items():
            if node.role == "leader":
                first = leaders.setdefault(node.term, name)
                assert first == name, f"{first} and {name} both lead term {node.term}"

    def same_commands_everywhere() -> None:
        assert not conflicts, conflicts[0]

    for name in NODES:
        sim.add_host(name, boot)
    sim.always("same commands everywhere", same_commands_everywhere)
    sim.always("one leader per term", one_leader_per_term)

    async def workload(name: str) -> None:
        client = Client(name, CLUSTER)
        rng = sim.random
        for number in range(operations):
            key = rng.choice(KEYS)
            try:
                match rng.choice(("get", "get", "put", "cas")):
                    case "get":
                        with sim.history.record(name, "get", key) as op:
                            op.result = await client.get(key, timeout=2.0)
                    case "put":
                        value = f"{name}-{number}"
                        with sim.history.record(name, "put", key, value) as op:
                            op.result = await client.put(key, value, timeout=2.0)
                    case "cas":
                        # Reading first makes the swap likely to succeed.
                        old = await client.get(key, timeout=2.0)
                        value = f"{name}-{number}"
                        with sim.history.record(name, "cas", key, old, value) as op:
                            op.result = await client.cas(key, old, value, timeout=2.0)
            except TimeoutError:
                pass  # the operation stays in the history with an unknown outcome
            await asyncio.sleep(rng.uniform(0, 0.4))
        client.close()

    machines = {f"c{i + 1}": sim.add_host(f"c{i + 1}") for i in range(clients)}
    await asyncio.gather(*(host.run(workload(name)) for name, host in machines.items()))

    # With the network whole and every machine up, the cluster has to make progress.
    await sim.faults_over()
    probe = Client("probe", CLUSTER)
    try:
        await machines["c1"].run(probe.put("probe", "done", timeout=10.0))
    except (TimeoutError, ProcessKilled):
        raise AssertionError("the cluster did not recover within 10s of the last fault") from None

    sim.history.check(KeyValue(), partition=KeyValue.key)
