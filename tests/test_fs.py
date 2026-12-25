from __future__ import annotations

import os
import sys

import pytest

from chronodb.errors import LockedError
from chronodb.fs import MemFileSystem, OsFileSystem, PowerCut


def write(fs, path, data, *, sync=False):
    f = fs.create(path)
    f.write(data)
    if sync:
        f.sync()
    f.close()


def survivors(make):
    """Run ``make(fs)`` then crash, for many seeds; collect what survived."""
    seen = set()
    for seed in range(60):
        fs = MemFileSystem(seed)
        make(fs)
        fs.crash()
        seen.add(tuple((p, fs.read(p)) for p in fs.tree()))
    return seen


def test_synced_file_with_synced_name_always_survives():
    def make(fs):
        write(fs, "a", b"hello", sync=True)
        fs.sync_dir("")

    assert survivors(make) == {(("a", b"hello"),)}


def test_unsynced_bytes_can_vanish_or_tear():
    def make(fs):
        write(fs, "a", b"safe", sync=True)
        fs.sync_dir("")
        f = fs.create("b")
        f.sync()
        fs.sync_dir("")
        f.write(b"0123456789" * 5)

    outcomes = {dict(s)["b"] for s in survivors(make)}
    assert b"" in outcomes  # nothing made it
    assert b"0123456789" * 5 in outcomes  # everything made it
    assert any(0 < len(x) < 50 for x in outcomes)  # a torn write
    assert any(x and not (b"0123456789" * 5).startswith(x) for x in outcomes)  # with garbage
    assert all(dict(s)["a"] == b"safe" for s in survivors(make))


def test_fsynced_file_without_directory_fsync_can_vanish():
    def make(fs):
        write(fs, "a", b"data", sync=True)

    outcomes = survivors(make)
    assert () in outcomes
    assert (("a", b"data"),) in outcomes


def test_rename_is_atomic_and_needs_a_directory_fsync():
    def make(fs):
        write(fs, "old", b"1", sync=True)
        write(fs, "new.tmp", b"2", sync=True)
        fs.sync_dir("")
        fs.replace("new.tmp", "old")

    outcomes = survivors(make)
    assert outcomes == {(("new.tmp", b"2"), ("old", b"1")), (("old", b"2"),)}


def test_directory_rename_moves_its_files():
    fs = MemFileSystem()
    fs.mkdir("blocks/x.tmp")
    write(fs, "blocks/x.tmp/f", b"1", sync=True)
    fs.sync_dir("blocks/x.tmp")
    fs.replace("blocks/x.tmp", "blocks/x")
    fs.sync_dir("blocks")
    fs.sync_dir("")
    fs.crash()
    assert fs.tree() == ["blocks/x/f"]


def test_crash_at_counts_operations_and_then_the_disk_is_dead():
    fs = MemFileSystem()
    fs.crash_at = 3
    f = fs.create("a")  # 1
    f.write(b"x")  # 2
    with pytest.raises(PowerCut):
        f.sync()  # 3
    with pytest.raises(PowerCut):
        fs.create("b")  # nothing reaches a dead disk
    with pytest.raises(PowerCut):
        fs.remove("a")
    fs.crash()
    fs.create("b").close()  # alive again
    assert fs.crashes == 1


def test_power_cut_is_not_an_ordinary_exception():
    assert not issubclass(PowerCut, Exception)


def test_memfs_basics():
    fs = MemFileSystem()
    fs.mkdir("d/e")
    write(fs, "d/e/f", b"abcdef")
    assert fs.listdir("d") == ["e"]
    assert fs.size("d/e/f") == 6
    assert fs.open_read("d/e/f").read_at(2, 3) == b"cde"
    fs.truncate("d/e/f", 2)
    assert fs.read("d/e/f") == b"ab"
    fs.flip_byte("d/e/f", 0)
    assert fs.read("d/e/f") != b"ab"
    fs.rmtree("d")
    assert not fs.exists("d")
    for call in (lambda: fs.read("nope"), lambda: fs.listdir("nope"), lambda: fs.remove("nope"),
                 lambda: fs.create("no/dir"), lambda: fs.replace("nope", "x")):  # fmt: skip
        with pytest.raises(FileNotFoundError):
            call()
    fs.lock()
    with pytest.raises(LockedError):
        fs.lock()
    fs.unlock()
    fs.lock()


def test_os_filesystem(tmp_path):
    fs = OsFileSystem(str(tmp_path))
    fs.mkdir("d/e")
    f = fs.create("d/e/f")
    f.write(b"abcdef")
    f.sync()
    f.close()
    fs.sync_dir("d/e")
    fs.sync_dir("")
    assert fs.read("d/e/f") == b"abcdef"
    assert fs.size("d/e/f") == 6
    reader = fs.open_read("d/e/f")
    assert reader.read_at(2, 3) == b"cde"
    reader.close()
    fs.truncate("d/e/f", 2)
    assert fs.read("d/e/f") == b"ab"
    fs.replace("d/e", "d/g")
    assert fs.listdir("d") == ["g"]
    assert fs.exists("d/g/f") and not fs.exists("d/e")
    fs.remove("d/g/f")
    fs.rmtree("d")
    assert fs.listdir("") == []


def test_os_lock_excludes_a_second_holder(tmp_path):
    first = OsFileSystem(str(tmp_path))
    second = OsFileSystem(str(tmp_path))
    first.lock()
    with pytest.raises(LockedError, match="in use by another process"):
        second.lock()
    first.unlock()
    second.lock()
    second.unlock()
    first.unlock()  # unlocking twice is harmless


@pytest.mark.skipif(
    sys.platform == "win32", reason="chmod does not make a directory read-only on Windows"
)
def test_os_errors_are_os_errors(tmp_path):
    if os.geteuid() == 0:
        pytest.skip("root ignores file permissions")
    locked = tmp_path / "ro"
    locked.mkdir()
    locked.chmod(0o500)
    try:
        with pytest.raises(PermissionError):
            OsFileSystem(str(locked)).create("f")
    finally:
        locked.chmod(0o700)
