"""The event loop: virtual time, ordering, and making sure errors never get lost."""

import asyncio
import logging
import os
import random
import time
import uuid

import pytest

from simquake import Simulation, SimulationError, scenario
from simquake.environment import EPOCH


def run(function, seed=0, **options):
    """Run ``function(sim)`` once and return the result, raising if it failed."""
    result = scenario(**options)(function).run(seed)
    assert result.ok, result.message
    return result


def test_time_is_virtual():
    async def day(sim):
        await asyncio.sleep(24 * 3600)
        assert sim.now == 24 * 3600

    started = time.perf_counter()
    assert run(day, time_limit=1e6).virtual_time == 24 * 3600
    assert time.perf_counter() - started < 1


def test_callbacks_of_one_process_stay_in_order():
    async def check(sim):
        seen = []
        for number in range(100):
            asyncio.get_running_loop().call_soon(seen.append, number)
        await asyncio.sleep(0.1)
        assert seen == list(range(100))

    for seed in range(5):
        run(check, seed)


def interleaving(seed):
    order = []

    async def check(sim: Simulation):
        async def boot(host):
            for _ in range(5):
                order.append(host.name)
                await asyncio.sleep(0)

        for name in "abc":
            sim.add_host(name, boot)
        await asyncio.sleep(1)

    run(check, seed)
    return "".join(order)


def test_the_seed_decides_how_hosts_interleave():
    assert interleaving(1) == interleaving(1)
    assert len({interleaving(seed) for seed in range(10)}) > 5


def test_standard_asyncio_tools_work():
    async def check(sim):
        async with asyncio.TaskGroup() as group:
            tasks = [group.create_task(asyncio.sleep(i, i)) for i in range(3)]
        assert [t.result() for t in tasks] == [0, 1, 2]
        with pytest.raises(TimeoutError):
            async with asyncio.timeout(1):
                await asyncio.Event().wait()
        with pytest.raises(TimeoutError):
            await asyncio.wait_for(asyncio.sleep(10), 1)
        assert await asyncio.to_thread(lambda: 42) == 42
        queue = asyncio.Queue(1)
        await queue.put(1)
        assert await queue.get() == 1

    run(check)


def test_time_random_and_uuid_are_reproducible():
    def sample():
        values = []

        async def check(sim):
            await asyncio.sleep(1.5)
            values.extend([time.time(), time.monotonic(), random.random(), uuid.uuid4().hex, os.urandom(8)])
            sample_list = list(range(20))
            random.shuffle(sample_list)
            values.append(sample_list)

        run(check, seed=3)
        return values

    first = sample()
    assert first == sample()
    assert first[:2] == [EPOCH + 1.5, 1.5]


def test_the_environment_is_restored():
    before = (time.time, time.sleep, random.random, os.urandom, logging.getLogger().handlers[:])

    async def fails(sim):
        raise ValueError("boom")

    result = scenario()(fails).run(0)
    assert result.signature == "exception:ValueError"
    assert before == (time.time, time.sleep, random.random, os.urandom, logging.getLogger().handlers[:])


def test_blocking_sleep_is_reported():
    async def check(sim):
        time.sleep(1)

    with pytest.raises(SimulationError, match="block the event loop"):
        scenario()(check).run(0)


@pytest.mark.parametrize(
    ("body", "signature"),
    [
        (lambda: asyncio.Event().wait(), "Deadlock"),
        (lambda: asyncio.sleep(100), "TimeLimitExceeded"),
        (lambda: spin(), "Livelock"),
    ],
)
def test_scenarios_that_never_finish(body, signature):
    async def check(sim):
        await body()

    assert scenario(time_limit=50, max_steps=1000)(check).run(0).signature == signature


async def spin():
    while True:
        await asyncio.sleep(0)


def test_a_crashing_program_fails_the_run():
    async def check(sim):
        async def boot(host):
            raise KeyError("missing")

        sim.add_host("n1", boot)
        await asyncio.sleep(1)

    result = scenario()(check).run(0)
    assert result.signature == "crash:n:KeyError"


def test_a_failed_assertion_in_a_background_task_is_not_lost():
    async def check(sim):
        async def broken():
            raise AssertionError("lost")

        asyncio.get_running_loop().create_task(broken())
        await asyncio.sleep(1)

    assert scenario()(check).run(0).signature == "exception:AssertionError"


def test_misuse_is_reported_even_if_the_application_hides_it():
    async def check(sim):
        try:
            time.sleep(1)
        except Exception:
            pass
        await asyncio.sleep(1)

    with pytest.raises(SimulationError, match="block the event loop"):
        scenario()(check).run(0)


def test_logging_lands_on_the_timeline():
    async def check(sim):
        async def boot(host):
            logging.getLogger("app").info("hello from %s", host.name)

        sim.add_host("n1", boot)
        await asyncio.sleep(1)

    trace = run(check).trace
    assert [(e.host, e.detail) for e in trace.select("log")] == [("n1", "hello from n1")]


def test_invariants_are_checked_after_every_event():
    async def check(sim):
        counter = [0]

        async def boot(host):
            while True:
                await asyncio.sleep(1)
                counter[0] += 1
                await asyncio.sleep(0)
                counter[0] -= 1

        sim.add_host("n1", boot)
        sim.always("counter is zero", lambda: counter[0] == 0)
        await asyncio.sleep(10)

    result = scenario()(check).run(0)
    assert (result.signature, result.virtual_time) == ("invariant:counter is zero", 1.0)
