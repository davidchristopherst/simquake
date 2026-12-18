"""The disk. I crash it with many seeds and compare every outcome I think is possible."""

import random

import pytest

from simquake import LocalFilesystem, SimDisk


def crash_outcomes(prepare, observe, tries=300):
    """Every state ``observe`` reports after power losses with different luck."""
    outcomes = set()
    for seed in range(tries):
        disk = SimDisk(random.Random(seed))
        prepare(disk)
        disk.detach_process()
        disk.lose_power()
        outcomes.add(observe(disk))
    return outcomes


def content(disk, name="f"):
    return disk.open(name).read() if disk.exists(name) else None


def synced_file(disk, data=b""):
    file = disk.open("f", create=True)
    file.write(data)
    file.fsync()
    disk.sync_directory()
    return file


def test_synced_data_survives_power_loss():
    assert crash_outcomes(lambda d: synced_file(d, b"safe"), content) == {b"safe"}


def test_unsynced_writes_may_vanish_tear_or_land_out_of_order():
    def prepare(disk):
        file = synced_file(disk)
        file.write(b"AA")
        file.write(b"BB")

    outcomes = crash_outcomes(prepare, content)
    assert outcomes == {b"", b"AA", b"AABB", b"AAB", b"\0\0BB", b"\0\0B"}


def test_a_new_file_needs_its_directory_synced():
    def prepare(disk):
        file = disk.open("f", create=True)
        file.write(b"data")
        file.fsync()

    assert crash_outcomes(prepare, content) == {None, b"data"}


def test_rename_without_fsync_can_expose_an_empty_file():
    def prepare(disk):
        synced_file(disk, b"old")
        new = disk.open("new", create=True)
        new.write(b"new")
        disk.replace("new", "f")

    outcomes = crash_outcomes(prepare, content)
    assert {b"old", b"new", b""} <= outcomes


def test_rename_after_fsync_is_atomic():
    def prepare(disk):
        synced_file(disk, b"old")
        new = disk.open("new", create=True)
        new.write(b"new")
        new.fsync()
        disk.replace("new", "f")

    assert crash_outcomes(prepare, content) == {b"old", b"new"}


def test_a_killed_process_loses_its_handles_but_no_data():
    disk = SimDisk(random.Random(0))
    file = disk.open("f", create=True)
    file.write(b"cached")
    disk.detach_process()
    with pytest.raises(ValueError):
        file.write(b"x")
    assert content(disk) == b"cached"


def exercise(fs):
    """A sequence of operations that must look the same on both implementations."""
    with pytest.raises(FileNotFoundError):
        fs.open("a")
    file = fs.open("a", create=True)
    seen = [
        file.write(b"hello world"),
        file.seek(6),
        file.read(3),
        file.tell(),
        file.seek(-2, 2),
        file.read(),
    ]
    file.seek(14)
    file.write(b"!")
    file.truncate(5)
    file.seek(0)
    seen += [file.read(), file.seek(0, 2)]
    file.fsync()
    file.close()
    fs.replace("a", "b")
    fs.sync_directory()
    seen += [fs.listdir(), fs.exists("a"), fs.open("b").read()]
    fs.remove("b")
    return [*seen, fs.listdir()]


def test_simulated_and_real_filesystems_agree(tmp_path):
    assert exercise(SimDisk(random.Random(0))) == exercise(LocalFilesystem(tmp_path / "root"))
