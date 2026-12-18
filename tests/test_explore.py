"""Fault plans, shrinking, the command line and replaying failures in a new process."""

import asyncio
import json
import os
import subprocess
import sys
from pathlib import Path

import pytest

from simquake import Fault, FaultConfig, SimulationError, check, render_svg, scenario, shrink

HOSTS = ("a", "b", "c")
SOURCE = """
import asyncio
from simquake import FaultConfig, scenario

@scenario(faults=FaultConfig(targets=("a", "b"), stop=30))
async def fragile(sim, limit=2):
    async def boot(host):
        while True:
            await asyncio.sleep(0.1)
    for name in ("a", "b"):
        sim.add_host(name, boot)
    sim.always("one host is up", lambda: any(h.up for h in sim.hosts.values()))
    await asyncio.sleep(30)
"""


@scenario(faults=FaultConfig(targets=HOSTS, stop=30.0, mean_interval=0.7, swarm=False))
async def two_down(sim):
    """Fails when a and b are down at the same time."""
    for name in HOSTS:
        sim.add_host(name)
    sim.always("a or b is up", lambda: sim.hosts["a"].up or sim.hosts["b"].up)
    await asyncio.sleep(30)


def first_failure(target, seeds=range(50)):
    return next(r for r in map(target.run, seeds) if not r.ok)


def test_plans_are_reproducible_and_stay_inside_their_window():
    config = FaultConfig(targets=HOSTS, start=1.0, stop=10.0, mean_interval=0.5)
    kinds = set()
    for seed in range(200):
        plan = config.generate(seed)
        assert plan == config.generate(seed)
        for fault in plan:
            kinds.add(fault.kind)
            assert fault.at >= 1.0
            assert fault.at + fault.duration <= 10.002
            assert Fault.from_json(json.loads(json.dumps(fault.to_json()))) == fault
    assert kinds == set(config.weights)


def test_invalid_faults_are_rejected():
    with pytest.raises(SimulationError, match="unknown fault kind"):
        Fault(1, "meteor", ("a",))
    with pytest.raises(SimulationError, match="others"):
        Fault(1, "partition", ("a",))
    with pytest.raises(SimulationError, match="unknown hosts"):
        two_down.run(0, [Fault(1, "kill", ("nobody",))])


def test_shrinking_keeps_only_the_faults_that_matter():
    failing = first_failure(two_down)
    assert len(failing.plan) > 4
    small = shrink(two_down, failing).result
    assert small.signature == failing.signature
    assert small.calm
    assert len(small.plan) == 2
    assert {f.hosts for f in small.plan} == {("a",), ("b",)}


def test_check_reports_a_shrunk_failure():
    with pytest.raises(AssertionError) as caught:
        check(two_down, range(50))
    text = str(caught.value)
    assert "invariant 'a or b is up' violated" in text
    assert "fault plan (no background noise)" in text


def test_the_diagram_is_well_formed_xml():
    import xml.etree.ElementTree as ElementTree

    result = first_failure(two_down)
    root = ElementTree.fromstring(render_svg(result))
    assert root.tag.endswith("svg")


def command(*arguments, cwd, hash_seed):
    return subprocess.run(
        [sys.executable, "-m", "simquake", *arguments],
        cwd=cwd,
        env={**os.environ, "PYTHONHASHSEED": hash_seed},
        capture_output=True,
        text=True,
        timeout=120,
    )


def test_command_line_finds_saves_and_replays_a_failure(tmp_path: Path):
    (tmp_path / "fragile.py").write_text(SOURCE)
    found = command("run", "fragile.py:fragile", "-n", "200", "-j", "2", cwd=tmp_path, hash_seed="1")
    assert found.returncode == 1, found.stderr
    (artifact,) = (tmp_path / "failures").iterdir()

    svg = tmp_path / "out.svg"
    replayed = command("replay", str(artifact), "--svg", str(svg), cwd=tmp_path, hash_seed="2")
    assert replayed.returncode == 0, replayed.stdout + replayed.stderr
    assert "reproduced exactly: invariant:one host is up" in replayed.stdout
    assert svg.exists()

    assert command("verify", "fragile.py:fragile", cwd=tmp_path, hash_seed="3").returncode == 0
    missing = command("run", "nothing.py:here", cwd=tmp_path, hash_seed="0")
    assert missing.returncode == 2
    assert "cannot load nothing.py" in missing.stderr


def test_results_do_not_depend_on_the_number_of_workers(tmp_path: Path, monkeypatch):
    from simquake.explore import run_seeds

    (tmp_path / "fragile.py").write_text(SOURCE)
    monkeypatch.chdir(tmp_path)
    digests = [
        [r.digest for r in run_seeds("fragile.py:fragile", range(12), {}, workers)] for workers in (1, 3)
    ]
    assert digests[0] == digests[1]
