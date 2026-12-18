"""The network, checked against what I expect real TCP and UDP to do."""

import asyncio

import pytest
from test_loop import run

from simquake import Fault, NetworkConfig, ProcessKilled, scenario

PLAIN = NetworkConfig().calm()


async def echo(host):
    async def serve(reader, writer):
        try:
            while data := await reader.read(1000):
                writer.write(data)
                await writer.drain()
        except OSError:
            pass
        writer.close()

    async with await asyncio.start_server(serve, "0.0.0.0", 7000) as server:
        await server.serve_forever()


def world(client, plan=(), **options):
    """Run ``client(sim)`` on host ``c`` next to an echo server on host ``s``."""

    async def check(sim):
        sim.add_host("s", echo)
        machine = sim.add_host("c")
        await machine.run(client(sim))

    return scenario(**options)(check).run(0, plan)


def ok(result):
    assert result.ok, result.message
    return result


def test_streams_deliver_everything_in_order_however_it_is_split():
    payload = bytes(range(256)) * 200

    async def client(sim):
        reader, writer = await asyncio.open_connection("s", 7000)
        for start in range(0, len(payload), 1000):
            writer.write(payload[start : start + 1000])
            await writer.drain()
        writer.write_eof()
        assert await reader.read() == payload
        writer.close()
        await writer.wait_closed()

    ok(world(client, network=NetworkConfig(split_probability=1.0)))


def test_one_write_can_arrive_in_several_pieces():
    async def client(sim):
        reader, writer = await asyncio.open_connection("s", 7000)
        sizes = set()
        for _ in range(50):
            writer.write(b"x" * 100)
            first = await reader.read(1000)
            sizes.add(len(first))
            if len(first) < 100:
                await reader.readexactly(100 - len(first))
        assert len(sizes) > 5

    ok(world(client, network=NetworkConfig(split_probability=0.5)))


def test_connecting_to_a_closed_port_is_refused():
    async def client(sim):
        with pytest.raises(ConnectionRefusedError):
            await asyncio.open_connection("s", 1)

    ok(world(client))


def test_connecting_to_a_dead_host_times_out():
    async def client(sim):
        sim.hosts["s"].lose_power()
        started = sim.now
        with pytest.raises(TimeoutError):
            await asyncio.open_connection("s", 7000)
        assert 9 < sim.now - started < 11

    ok(world(client))


def test_a_short_partition_only_delays_data():
    async def client(sim):
        reader, writer = await asyncio.open_connection("s", 7000)
        await asyncio.sleep(1.5 - sim.now)
        writer.write(b"one")
        writer.write(b"two")
        assert await reader.readexactly(6) == b"onetwo"
        assert 4.0 <= sim.now < 4.5

    ok(world(client, [Fault(1.0, "partition", ("s",), 3.0, ("c",))], network=PLAIN))


def test_a_long_partition_resets_the_sender():
    async def client(sim):
        reader, writer = await asyncio.open_connection("s", 7000)
        await asyncio.sleep(2 - sim.now)
        writer.write(b"lost")
        with pytest.raises(ConnectionResetError):
            await reader.read(10)
        assert 16 < sim.now < 18

    ok(world(client, [Fault(1.0, "partition", ("s",), 100.0, ("c",))]))


def test_a_oneway_fault_lets_the_other_direction_through():
    async def client(sim):
        reader, writer = await asyncio.open_connection("s", 7000)
        await asyncio.sleep(2 - sim.now)
        writer.write(b"ping")
        with pytest.raises(TimeoutError):
            await asyncio.wait_for(reader.read(10), 1)
        assert any(e.time > 2 for e in sim.trace.select("net.data") if e.host == "s")

    ok(world(client, [Fault(1.0, "oneway", ("s",), 100.0, ("c",))]))


def test_killing_a_process_resets_its_connections_at_once():
    async def client(sim):
        reader, _ = await asyncio.open_connection("s", 7000)
        sim.hosts["s"].kill()
        started = sim.now
        with pytest.raises(ConnectionResetError):
            await reader.read(10)
        assert sim.now - started < 0.5

    ok(world(client))


def test_power_loss_is_silent_until_the_host_is_back():
    async def client(sim):
        reader, writer = await asyncio.open_connection("s", 7000)
        sim.hosts["s"].lose_power()
        with pytest.raises(TimeoutError):
            await asyncio.wait_for(reader.read(10), 5)
        writer.write(b"anyone?")
        await asyncio.sleep(1)
        sim.hosts["s"].start()
        with pytest.raises(ConnectionResetError):
            await reader.read(10)

    ok(world(client))


def test_killed_processes_do_not_run_cleanup_code():
    cleaned = []

    async def check(sim):
        async def boot(host):
            try:
                await asyncio.sleep(1000)
            finally:
                cleaned.append(sim.now)
                sim.note("cleanup ran")

        host = sim.add_host("n1", boot)
        await asyncio.sleep(1)
        host.kill()
        await asyncio.sleep(1)
        assert not cleaned

    run(check)


def test_waiting_for_work_on_a_dead_host_fails():
    async def check(sim):
        host = sim.add_host("n1")
        asyncio.get_running_loop().call_later(1, host.kill)
        with pytest.raises(ProcessKilled):
            await host.run(asyncio.sleep(10))

    run(check)


def test_a_paused_host_resumes_where_it_stopped():
    async def check(sim):
        ticks = []

        async def boot(host):
            while True:
                await asyncio.sleep(1)
                ticks.append(sim.now)

        sim.add_host("n1", boot)
        await asyncio.sleep(10)
        assert ticks[:4] == [1, 2, 7.5, 8.5]

    assert scenario()(check).run(0, [Fault(2.5, "pause", ("n1",), 5.0)]).ok


def test_writers_feel_backpressure():
    async def check(sim):
        release = asyncio.Event()

        async def boot(host):
            async def serve(reader, writer):
                await release.wait()
                while await reader.read(65536):
                    pass
                writer.close()

            async with await asyncio.start_server(serve, port=7000) as server:
                await server.serve_forever()

        sim.add_host("s", boot)

        async def client():
            _, writer = await asyncio.open_connection("s", 7000)
            sent = 0
            with pytest.raises(TimeoutError):
                async with asyncio.timeout(5):
                    while True:
                        writer.write(b"x" * 10_000)
                        sent += 10_000
                        await writer.drain()
            assert 64 * 1024 < sent < 1_000_000
            release.set()
            async with asyncio.timeout(5):
                await writer.drain()

        await sim.add_host("c").run(client())

    run(check)


def test_server_wait_closed_waits_for_connections():
    async def check(sim):
        async def serve(reader, writer):
            await reader.read()
            writer.close()

        server = await asyncio.start_server(serve, port=9)
        _, writer = await asyncio.open_connection("localhost", 9)
        await asyncio.sleep(0.1)
        server.close()
        waiting = asyncio.ensure_future(server.wait_closed())
        await asyncio.sleep(1)
        assert not waiting.done()
        writer.close()
        await asyncio.wait_for(waiting, 1)
        with pytest.raises(ConnectionRefusedError):
            await asyncio.open_connection("localhost", 9)

    run(check)


def test_datagrams_can_be_lost_duplicated_and_reordered():
    async def check(sim):
        received = []

        class Receiver(asyncio.DatagramProtocol):
            def datagram_received(self, data, addr):
                received.append(int(data))

        async def boot(host):
            await host_loop().create_datagram_endpoint(Receiver, local_addr=("0.0.0.0", 53))

        def host_loop():
            return asyncio.get_running_loop()

        async def client():
            transport, _ = await host_loop().create_datagram_endpoint(
                asyncio.DatagramProtocol, remote_addr=("s", 53)
            )
            for number in range(500):
                transport.sendto(str(number).encode())
            await asyncio.sleep(1)

        sim.add_host("s", boot)
        sender = sim.add_host("c")
        await asyncio.sleep(0.1)
        await sender.run(client())
        assert 350 < len(set(received)) < 450
        assert len(received) > len(set(received))
        assert received != sorted(received)

    run(check, network=NetworkConfig(datagram_loss=0.2, datagram_duplication=0.1))
