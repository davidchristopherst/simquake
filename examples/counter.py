"""A small counter server that loses data, and the test that catches it.

I wrote this as the shortest example I could think of where the code looks fine
and still loses updates. The server writes a temp file and renames it, which most
of us have done at some point, but it never calls fsync.

simquake run examples/counter.py:counter            # finds a lost update
simquake run examples/counter.py:counter -p fixed=True
"""

import asyncio

from simquake import FaultConfig, scenario


async def counter_server(host, fixed):
    """The program under test: ordinary asyncio, plus a filesystem passed in."""
    disk = host.disk
    value = int(disk.open("value").read() or 0) if disk.exists("value") else 0

    async def handle(reader, writer):
        nonlocal value
        try:
            while await reader.readline():
                value += 1
                file = disk.open("value.tmp", create=True)
                file.write(str(value).encode())
                if fixed:
                    file.fsync()
                disk.replace("value.tmp", "value")
                if fixed:
                    disk.sync_directory()
                writer.write(b"%d\n" % value)
                await writer.drain()
        except OSError:
            pass
        writer.close()

    async with await asyncio.start_server(handle, port=8000) as server:
        await server.serve_forever()


@scenario(faults=FaultConfig(targets=["server"], stop=10))
async def counter(sim, fixed=False):
    sim.add_host("server", lambda host: counter_server(host, fixed))
    client = sim.add_host("client")

    async def increment():
        reader, writer = await asyncio.open_connection("server", 8000)
        writer.write(b"+1\n")
        reply = await reader.readline()
        writer.close()
        return int(reply)

    highest = 0
    while sim.now < 12:
        try:
            value = await client.run(asyncio.wait_for(increment(), 1))
        except (OSError, ValueError):
            continue  # the server is down, or died before it answered
        assert value > highest, f"the server said {highest}, and later {value}"
        highest = value
        await asyncio.sleep(0.1)
