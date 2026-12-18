"""Run one node, or a client command, on a real network.

cd examples
CLUSTER=n1=127.0.0.1:7001,n2=127.0.0.1:7002,n3=127.0.0.1:7003
python -m raftkv.serve node n1 --cluster $CLUSTER --data /tmp/raft/n1 &
python -m raftkv.serve node n2 --cluster $CLUSTER --data /tmp/raft/n2 &
python -m raftkv.serve node n3 --cluster $CLUSTER --data /tmp/raft/n3 &
python -m raftkv.serve put greeting hello --cluster $CLUSTER
python -m raftkv.serve get greeting --cluster $CLUSTER
"""

from __future__ import annotations

import argparse
import asyncio
import logging
import uuid

from simquake import LocalFilesystem

from .client import Client
from .node import RaftNode
from .wire import Address


def parse_cluster(text: str) -> dict[str, Address]:
    cluster = {}
    for part in text.split(","):
        name, _, address = part.partition("=")
        host, _, port = address.rpartition(":")
        cluster[name] = (host, int(port))
    return cluster


def main() -> None:
    parser = argparse.ArgumentParser(description="raftkv on a real network")
    commands = parser.add_subparsers(dest="command", required=True)
    node = commands.add_parser("node")
    node.add_argument("name")
    node.add_argument("--data", required=True, help="directory for the write-ahead log")
    get = commands.add_parser("get")
    get.add_argument("key")
    put = commands.add_parser("put")
    put.add_argument("key")
    put.add_argument("value")
    for command in (node, get, put):
        command.add_argument("--cluster", type=parse_cluster, required=True)
    args = parser.parse_args()

    if args.command == "node":
        logging.basicConfig(level=logging.INFO, format=f"%(asctime)s {args.name} %(message)s")
        raft = RaftNode(args.name, args.cluster, LocalFilesystem(args.data))
        try:
            asyncio.run(raft.run())
        except KeyboardInterrupt:
            pass
        return

    async def once() -> object:
        client = Client(uuid.uuid4().hex, args.cluster)
        try:
            if args.command == "get":
                return await client.get(args.key)
            return await client.put(args.key, args.value)
        finally:
            client.close()

    print(asyncio.run(once()))


if __name__ == "__main__":
    main()
