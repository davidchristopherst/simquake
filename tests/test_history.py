"""The linearizability checker, compared against a brute-force version I can trust."""

import asyncio
import itertools
import random

import pytest

from simquake import UNKNOWN, KeyValue, Operation, Register, scenario
from simquake.history import find_violation


def op(name, *args, result, at, until=float("inf")):
    return Operation("c", name, args, result, called=at, returned=until)


def linearizable(operations, initial=None):
    return find_violation(Register(initial), operations) is None


def test_sequential_history():
    assert linearizable([op("put", 1, result=True, at=1, until=2), op("get", result=1, at=3, until=4)])
    assert not linearizable([op("put", 1, result=True, at=1, until=2), op("get", result=None, at=3, until=4)])


def test_concurrent_reads_may_disagree_only_in_one_direction():
    write = op("put", 1, result=True, at=1, until=10)
    old, new = op("get", result=None, at=2, until=3), op("get", result=1, at=4, until=5)
    assert linearizable([write, old, new])
    old_later = op("get", result=None, at=6, until=7)
    assert not linearizable([write, new, old_later])


def test_an_unknown_write_may_happen_late_or_never():
    write = op("put", 1, result=UNKNOWN, at=1)
    assert linearizable([write, op("get", result=None, at=2, until=3)])
    assert linearizable([write, op("get", result=None, at=2, until=3), op("get", result=1, at=4, until=5)])
    assert not linearizable(
        [write, op("get", result=1, at=2, until=3), op("get", result=None, at=4, until=5)]
    )


def brute_force(operations):
    """Try every order of every subset that contains all the definite operations."""
    model = Register(0)
    definite = [o for o in operations if o.result is not UNKNOWN]
    unknown = [o for o in operations if o.result is UNKNOWN]
    for count in range(len(unknown) + 1):
        for extra in itertools.combinations(unknown, count):
            for order in itertools.permutations([*definite, *extra]):
                if any(b.returned < a.called for a, b in itertools.combinations(order, 2)):
                    continue
                state, valid = 0, True
                for operation in order:
                    valid, state = model.apply(state, operation)
                    if not valid:
                        break
                if valid:
                    return True
    return False


def test_checker_agrees_with_brute_force():
    rng = random.Random(1)
    verdicts = {True: 0, False: 0}
    for _ in range(1500):
        count = rng.randint(1, 5)
        moments = rng.sample(range(100), 2 * count)
        operations = []
        for index in range(count):
            start, end = sorted(moments[2 * index : 2 * index + 2])
            unknown = rng.random() < 0.2
            until = float("inf") if unknown else end
            name = rng.choice(("get", "put", "cas"))
            args = {"get": (), "put": (rng.randrange(3),), "cas": (rng.randrange(3), rng.randrange(3))}[name]
            result = {"get": rng.randrange(3), "put": True, "cas": rng.random() < 0.5}[name]
            operations.append(op(name, *args, result=UNKNOWN if unknown else result, at=start, until=until))
        expected = brute_force(operations)
        assert linearizable(operations, initial=0) == expected, "\n".join(map(str, operations))
        verdicts[expected] += 1
    assert min(verdicts.values()) > 200


def test_recording_and_partitioning():
    async def check(sim):
        with sim.history.record("c", "put", "a", 1) as put:
            await asyncio.sleep(1)
            put.result = True
        with pytest.raises(TimeoutError), sim.history.record("c", "put", "b", 2):
            raise TimeoutError
        with sim.history.record("c", "get", "a") as get:
            get.result = 2
        sim.history.check(KeyValue(), partition=KeyValue.key)

    result = scenario()(check).run(0)
    assert result.signature == "not-linearizable"
    assert "for 'a'" in result.message
