# simquake

[![CI](https://github.com/davidchristopherst/simquake/actions/workflows/ci.yml/badge.svg)](https://github.com/davidchristopherst/simquake/actions/workflows/ci.yml)

Deterministic simulation testing for asyncio.

I've made this project because the worst bugs in networked code are the ones you can't reproduce. A machine dies at just the wrong moment, a message shows up late, and by the time you look at the logs it's gone.

simquake runs your real asyncio program inside a simulated world, where the clock, the network, the disks and the crashes all come from one seed. It tries thousands of seeds until one breaks your program, cuts that run down to the few faults that matter, and lets you replay it exactly, as many times as you need.

Your code keeps using plain `asyncio.open_connection`, `asyncio.start_server`, `asyncio.sleep`, `random` and `time`. You don't write any mocks, and I've kept the project free of runtime dependencies.

![A stale read found by simquake](docs/stale-read.svg)

simquake drew this diagram itself, for a bug I planted in the Raft store under `examples/`. n2 is the leader until it can no longer send to its peers. n3 gets elected, and c2's write of `c2-17` to `y` goes through there. Then c1 asks n2, which still thinks it's the leader, and gets the old value `c2-16`. The original run had five faults, and the shrinker got it down to one.

## Quick start

```bash
pip install git+https://github.com/davidchristopherst/simquake
```

Here's a counter that saves every update with the usual write-then-rename trick (it's in [`examples/counter.py`](examples/counter.py)):

```python
file = disk.open("value.tmp", create=True)
file.write(str(value).encode())
disk.replace("value.tmp", "value")
writer.write(b"%d\n" % value)
```

To test it, I write a scenario. It sets up the machines, drives them, and says what has to stay true:

```python
@scenario(faults=FaultConfig(targets=["server"], stop=10))
async def counter(sim):
    sim.add_host("server", counter_server)
    client = sim.add_host("client")
    ...
    value = await client.run(increment())
    assert value > highest, f"the server said {highest}, and later {value}"
```

```
$ simquake run examples/counter.py:counter
seed 1 failed with 10 faults: exception:AssertionError
shrunk to 1 faults in 19 runs

counter failed with seed 1: AssertionError: the server said 9, and later 1

fault plan (no background noise):
  t=0.821    power     server for 0.011s

    0.8210  server  power
    0.8210  server  disk  lost 9 unsynced operations
    0.8320  server  start
    0.9200  driver  failure  AssertionError: the server said 9, and later 1

replay with: simquake replay failures/counter-1.json
```

The code looks fine, but I never synced the file, so a single power cut throws away updates the clients had already been told about. Run it with `-p fixed=True` and it calls `fsync` and passes.

You can also use it from a normal unit test. `check` raises an `AssertionError` with the shrunk plan and the timeline in it:

```python
def test_counter():
    simquake.check(counter, seeds=range(200))
```

## What I simulate

| | Behaviour |
|---|---|
| Time | Virtual. It jumps to the next timer when nothing can run, so an hour of heartbeats takes moments. |
| Scheduling | Callbacks within a process keep asyncio's documented order. The seed decides how different hosts interleave. |
| TCP | Ordered bytes split at arbitrary points, backpressure, half-close, connect and retransmission timeouts. A partition delays data, and resets the connection only if it lasts. |
| UDP | Loss, duplication and reordering. |
| Disk | Unsynced writes may vanish, tear, or land out of order on power loss. Renames and new files need a directory sync. |
| Faults | `kill`, `power`, `pause`, `partition`, `oneway`, `slow`, and `clock` (wall-clock jumps, off by default). |

I kept `kill` and `power` separate on purpose, because they break different things. A killed process resets its connections but keeps its page cache. A host that loses power goes quiet and loses whatever wasn't synced.

There are a few ways to say what should hold:

- `sim.always(name, check)`, checked after every event;
- `await sim.eventually(name, check, within=...)`;
- `sim.history.check(model)`, which checks whether the results your clients saw are linearizable;
- or just a plain `assert` in the scenario.

## Does it actually find bugs?

That was my first question too, so I built something hard to get right and broke it on purpose. [`examples/raftkv`](examples/raftkv) is a key-value store built on Raft, in about 600 lines of normal asyncio: elections, log replication, a checksummed write-ahead log and client sessions. The same code also runs on real sockets and files (see `serve.py` and `tests/test_raftkv.py`).

I planted six bugs in it that you can turn on by name. This is how many of 3,000 seeds caught each one:

| Planted bug | Swarm plans | Uniform plans | Faults after shrinking |
|---|---:|---:|---:|
| `ignore-log-in-vote`: votes for candidates whose log is behind | 2,102 | 2,196 | 1 |
| `stale-read`: the leader serves reads without checking it still leads | 392 | 292 | 1 |
| `no-sessions`: retried commands are applied twice | 359 | 239 | 1 |
| `ack-no-fsync`: followers acknowledge entries before they are durable | 240 | 108 | 3 |
| `blind-truncate`: a delayed message erases newer entries | 3 | 1 | 3 |
| `vote-no-fsync`: a crash lets a node vote twice in one term | 2 | 0 | 4 |

My first version drew every plan from the same average mix of faults, and it missed the last two bugs completely in 3,000 seeds. So I switched to swarm plans, where each seed picks its own subset of fault kinds, its own intensity and its own durations. The idea comes from a paper on swarm testing ([Groce et al., 2012](https://doi.org/10.1145/2338965.2336763)), and it's now the default.

With no bug turned on, the store passes 20,000 seeds. That's 91 hours of simulated time and 146 million events, and it took under six minutes on eight cores.

```bash
simquake run examples/raftkv/scenarios.py:raft -n 2000
simquake run examples/raftkv/scenarios.py:raft -p bug=vote-no-fsync
```

## How it works

1. `SimLoop` is my own implementation of the asyncio event loop interface, with one queue per simulated process. A context variable remembers which process owns each callback, so a task belongs to the host that created it and stops when that host dies. Killed coroutines don't get to run their `finally` blocks, because `kill -9` wouldn't let them either.
2. Every source of randomness gets its own stream from the seed: each link, each disk, each process. That way changing one thing disturbs the rest as little as possible.
3. Faults are an explicit list, not coin flips made along the way. You can read a plan, edit it, and shrink it.
4. The shrinker removes faults with delta debugging, retries smaller plans under a few other noise seeds, turns off the background noise and shortens what's left. It only accepts a smaller plan if it fails in the same way.
5. Every run produces a digest of all its scheduling and network decisions. `simquake replay` compares it with the saved one, and `simquake verify` runs seeds twice to catch nondeterminism in your own program.

If you want to read the code, I'd start with `loop.py` and then `shrink.py`.

## What it can't do

- A clean run is evidence, not proof. Two of the bugs above only showed up in about one seed in a thousand.
- Files go through a small `Filesystem` interface, because I don't intercept Python's built-in `open`. Use `LocalFilesystem` in production.
- I don't simulate TLS, subprocesses, signals, threads or raw sockets. `run_in_executor` just runs the function inline.
- If you did `from time import time` before the run, or you use C code that reads the clock (`datetime.now`), that escapes the simulation.
- Exact replay needs the same code and the same Python version, since asyncio itself changes between versions.
- The command line fixes `PYTHONHASHSEED` for you. Under pytest you need to set it yourself if your program iterates over sets.

## Credits

I got the idea from how [FoundationDB](https://apple.github.io/foundationdb/testing.html) is tested. The history checker follows [Wing and Gong](https://doi.org/10.1006/jpdc.1993.1015), with Lowe's memoisation on top.

## Development

```bash
pip install -e '.[dev]'
pytest && ruff check . && mypy
```

The tests take about a minute and a half. I've run them on Python 3.11, 3.12, 3.13 and 3.14.

If you find a bug or something that doesn't behave like the real thing, please open an issue. The scenario and the JSON file from `failures/` are usually all I need to reproduce it.

MIT licensed.
