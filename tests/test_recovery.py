"""Crash recovery: what survives a power cut, and what the harness can catch."""

from __future__ import annotations

import os
import subprocess
import sys

import pytest

from chronodb import crashtest, faults, wal
from chronodb.db import DB, Options
from chronodb.errors import CorruptionError
from chronodb.fs import MemFileSystem, PowerCut
from chronodb.verify import verify

from .conftest import bits, dump, lab

A = lab("cpu", host="a")
B = lab("cpu", host="b")
OPTIONS = Options(block_range=100, max_chunk_samples=4, wal_segment_bytes=1024, retention=0)


def workload(db, acked, start=0, rounds=60):
    """Write batches; record each one in ``acked`` only once it is acknowledged."""
    for i in range(start, start + rounds):
        t = i * 11
        batch = [(A, t, float(i)), (B, t, i * 0.5), (A, t + 5, -float(i))]
        db.append(batch)
        acked.append(batch)
        if i % 17 == 16:
            db.flush()
        if i % 23 == 22:
            db.compact()


def as_model(batches):
    model = {}
    for batch in batches:
        for labels, t, v in batch:
            entry = model.setdefault(labels, ([], []))
            entry[0].append(t)
            entry[1].append(v)
    return {labels: (ts, bits(vs)) for labels, (ts, vs) in model.items()}


def test_power_cut_at_every_single_file_operation():
    """Not random: cut the power at operation 1, then 2, then 3, ... to the end."""
    probe = MemFileSystem()
    with DB.open(fs=probe, options=OPTIONS) as db:
        workload(db, [])
        assert db.counters["blocks_written"] > 5 and db.counters["compactions"] > 0
    total = probe.ops
    assert total > 300
    phases = set()
    for cut in range(1, total + 1):
        fs = MemFileSystem(seed=cut)
        fs.crash_at = cut
        acked = []
        db = None
        try:
            db = DB.open(fs=fs, options=OPTIONS)
            workload(db, acked)
            db.close()
        except PowerCut:
            phases.add(db.phase if db is not None else "create")
        fs.crash()
        with DB.open(fs=fs, options=OPTIONS) as db:
            got = dump(db)
            want = as_model(acked)
            # The batch in flight may or may not have made it, but only whole.
            if got != want:
                next_i = len(acked)
                t = next_i * 11
                in_flight = [
                    (A, t, float(next_i)),
                    (B, t, next_i * 0.5),
                    (A, t + 5, -float(next_i)),
                ]
                assert got == as_model([*acked, in_flight]), f"cut at operation {cut}"
                acked.append(in_flight)
            # And the database keeps working afterwards.
            workload(db, acked, start=len(acked), rounds=5)
            assert dump(db) == as_model(acked)
        assert verify(fs).ok
    assert {"append", "flush", "checkpoint", "compact"} <= phases


def test_torn_final_record_is_dropped_and_reported(memfs):
    db = DB.open(fs=memfs, options=OPTIONS)
    db.append([(A, 1, 1.0)])
    db.append([(A, 2, 2.0)])
    db.close()
    name = memfs.listdir("wal")[-1]
    whole = memfs.read(f"wal/{name}")
    memfs.truncate(f"wal/{name}", len(whole) - 3)  # half of the second record
    report = verify(memfs)
    assert report.ok and "crash during a write" in report.notes[0]
    with DB.open(fs=memfs) as db:
        assert dump(db)[A][0] == [1]
        assert "dropped the last" in db.recovery.torn_tail
        assert db.recovery.samples_replayed == 1
        db.append([(A, 2, 2.5)])
    # The torn bytes were cut off for good: the next open is clean.
    with DB.open(fs=memfs) as db:
        assert db.recovery.torn_tail is None
        assert dump(db)[A] == ([1, 2], bits([1.0, 2.5]))
    assert verify(memfs).notes == []


def test_torn_segment_header_is_removed(memfs):
    DB.open(fs=memfs, options=OPTIONS).close()
    f = memfs.create("wal/00000009.log")
    f.write(b"CHRON")  # a crash while creating the next segment
    f.close()
    with DB.open(fs=memfs) as db:
        assert "header is cut short" in db.recovery.torn_tail
        db.append([(A, 1, 1.0)])
    assert "00000009.log" not in memfs.listdir("wal")
    with DB.open(fs=memfs) as db:
        assert dump(db)[A][0] == [1]


def test_damage_in_the_middle_of_the_log_refuses_to_open(memfs):
    options = Options(block_range=10**9, wal_segment_bytes=1024)
    with DB.open(fs=memfs, options=options) as db:
        for t in range(200):
            db.append([(A, t, float(t))])
    segments = memfs.listdir("wal")
    assert len(segments) >= 3
    memfs.flip_byte(f"wal/{segments[0]}", 100)
    with pytest.raises(CorruptionError, match=rf"wal/{segments[0]}: record at byte \d+ fails"):
        DB.open(fs=memfs)
    report = verify(memfs)
    assert not report.ok and segments[0] in report.problems[0]


def test_bit_rot_in_any_log_byte_never_returns_wrong_data(memfs):
    """Flip each byte of the newest segment: lose the tail at worst, never lie."""
    options = Options(block_range=10**9)
    with DB.open(fs=memfs, options=options) as db:
        for t in range(30):
            db.append([(A, t, float(t))])
    name = [n for n in memfs.listdir("wal") if memfs.size(f"wal/{n}") > wal.HEADER_SIZE][-1]
    original = memfs.read(f"wal/{name}")
    for i in range(len(original)):
        fs = MemFileSystem()
        fs.mkdir("wal")
        fs.mkdir("blocks")
        for path in ("chronodb.json", f"wal/{name}"):
            f = fs.create(path)
            f.write(memfs.read(path))
            f.close()
        fs.flip_byte(f"wal/{name}", i, 0x04)
        with DB.open(fs=fs, options=Options(read_only=True)) as db:
            got = dump(db).get(A, ([], []))
            n = len(got[0])
            assert n < 30 and db.recovery.torn_tail
            assert got == (list(range(n)), bits([float(t) for t in range(n)]))


def test_leftovers_of_a_crash_are_cleaned_up(memfs):
    with DB.open(fs=memfs, options=OPTIONS) as db:
        workload(db, [], rounds=20)
        want = dump(db)
    memfs.mkdir("blocks/b0000000900.tmp")
    f = memfs.create("blocks/b0000000900.tmp/chunks")
    f.write(b"half a block")
    f.close()
    memfs.mkdir("blocks/b0000000901.del")
    f = memfs.create("wal/00000099.log.tmp")
    f.write(b"half a checkpoint")
    f.close()
    assert len(verify(memfs).notes) == 3 and verify(memfs).ok
    with DB.open(fs=memfs) as db:
        assert dump(db) == want
        assert len(db.recovery.leftovers_removed) == 3
        db.flush()
        # Block numbers are never reused, even those of half-written blocks.
        assert max(memfs.listdir("blocks")) > "b0000000901"
    assert not [p for p in memfs.tree() if p.endswith(".tmp") or ".del" in p]


def test_parents_left_after_a_compaction_are_removed():
    """Crash after the merged block is durable but before its parents are deleted."""
    fs = MemFileSystem()
    options = Options(block_range=100, max_chunk_samples=4, auto_compact=False)
    acked = []
    with DB.open(fs=fs, options=options) as db:
        for i in range(80):
            batch = [(A, i * 11, float(i))]
            db.append(batch)
            acked.append(batch)
        db.flush()
        parents = fs.listdir("blocks")
        saved = {p: fs.read(p) for p in fs.tree("blocks")}
        assert db.compact() > 0
    # Put the parents back, as if their deletion never reached the disk.
    for path, data in saved.items():
        if not fs.exists(path):
            fs.mkdir(path.rsplit("/", 1)[0])
            f = fs.create(path)
            f.write(data)
            f.close()
    assert len(fs.listdir("blocks")) > len(parents) // 3
    report = verify(fs)
    assert report.ok and any("already merged" in n for n in report.notes)
    with DB.open(fs=fs, options=options) as db:
        assert dump(db) == as_model(acked)  # no sample twice
        assert db.recovery.leftovers_removed
    assert verify(fs).notes == []


def test_crash_between_block_and_checkpoint_does_not_duplicate_samples(memfs):
    """The log still holds samples that are already in a block: skip them."""
    acked = []
    db = DB.open(fs=memfs, options=OPTIONS)
    workload(db, acked, rounds=10)
    log_before = {p: memfs.read(p) for p in memfs.tree("wal")}
    db.flush()  # writes blocks, then replaces the log with a checkpoint
    db.close()
    for path in memfs.tree("wal"):
        memfs.remove(path)
    for path, data in log_before.items():  # the old, untrimmed log is back
        f = memfs.create(path)
        f.write(data)
        f.close()
    with DB.open(fs=memfs) as db:
        assert db.recovery.samples_skipped == 30 and db.recovery.samples_replayed == 0
        assert dump(db) == as_model(acked)


def test_a_series_can_come_back_under_a_new_number(memfs):
    """Found by the crash harness (seed 107): see the README.

    A series whose samples all moved to a block is forgotten. If the log was
    not trimmed (a crash got in first) and the series is then written again,
    the log defines it twice, under two numbers. Both must mean one series.
    """
    db = DB.open(fs=memfs, options=OPTIONS)
    db.append([(A, 0, 1.0)])
    log_before = {p: memfs.read(p) for p in memfs.tree("wal")}
    db.flush()
    db.close()
    for path, data in log_before.items():
        f = memfs.create(path)
        f.write(data)
        f.close()
    with DB.open(fs=memfs) as db:  # A is defined in the log but has no samples: forgotten
        db.append([(A, 500, 2.0)])  # A again, under the next number
    with DB.open(fs=memfs) as db:
        assert dump(db)[A] == ([0, 500], bits([1.0, 2.0]))
        db.append([(A, 600, 3.0)])
    with DB.open(fs=memfs) as db:
        assert dump(db)[A][0] == [0, 500, 600]
    assert verify(memfs).ok


def test_bad_log_contents_with_good_checksums(memfs):
    DB.open(fs=memfs, options=OPTIONS).close()

    def with_log(records):
        fs = MemFileSystem()
        fs.mkdir("wal")
        fs.mkdir("blocks")
        f = fs.create("chronodb.json")
        f.write(memfs.read("chronodb.json"))
        f.close()
        f = fs.create("wal/00000001.log")
        f.write(wal.encode_header(0) + b"".join(wal.encode_record(s, x) for s, x in records))
        f.close()
        return fs

    with pytest.raises(CorruptionError, match="unknown series number 7"):
        DB.open(fs=with_log([([], [(7, 1, 1.0)])]))
    with pytest.raises(CorruptionError, match="series number 1 is defined twice"):
        DB.open(fs=with_log([([(1, A), (1, B)], [])]))
    with pytest.raises(CorruptionError, match="bad series definition"):
        DB.open(fs=with_log([([(1, (("b", "1"), ("a", "2")))], [])]))
    # Out-of-order samples in a log are skipped, not trusted.
    with DB.open(fs=with_log([([(1, A)], [(1, 5, 1.0), (1, 3, 2.0), (1, 6, 3.0)])])) as db:
        assert dump(db)[A][0] == [5, 6]
        assert db.recovery.samples_skipped == 1


# --- the harness itself ----------------------------------------------------------------


def test_harness_finds_nothing_in_the_real_engine():
    report = crashtest.run_many(range(120))
    assert report["seeds_with_violations"] == 0, report["examples"]
    assert report["power_cuts"] > 300
    cuts = report["power_cuts_by_phase"]
    for phase in ("append", "flush", "checkpoint", "compact", "recover"):
        assert cuts.get(phase, 0) > 10, cuts
    assert report["acknowledged_samples"] > 50_000
    assert report["torn_log_tails_repaired"] > 5
    assert report["blocks_deleted_by_retention"] > 0


@pytest.mark.parametrize(
    ("bug", "expected"),
    [
        ("skip-wal-fsync", "acknowledged sample lost"),
        ("early-wal-truncate", "acknowledged sample lost"),
        ("compact-drop-last", "acknowledged sample lost"),
        ("xor-window", "wrong value"),
        ("dod-boundary", ""),
    ],
)
def test_harness_catches_planted_bugs(bug, expected):
    report = crashtest.run_many(range(120), bug=bug)
    assert report["seeds_with_violations"] >= 3, report
    assert any(expected in example for example in report["examples"]), report["examples"]
    assert not faults.ACTIVE


def test_harness_is_deterministic():
    one = crashtest.run_scenario(5)
    two = crashtest.run_scenario(5)
    assert one == two
    assert crashtest.run_scenario(6) != one


def test_harness_runs_in_parallel():
    serial = crashtest.run_many(range(8))
    parallel = crashtest.run_many(range(8), workers=2)
    serial.pop("seconds")
    parallel.pop("seconds")
    assert serial == parallel


# --- a real process, really killed -------------------------------------------------------

CHILD = r"""
import sys
from chronodb.db import DB, Options
from chronodb.labels import make_labels

labels = make_labels({"__name__": "kill_test"})
db = DB.open(sys.argv[1], Options(block_range=200, max_chunk_samples=8))
start = int(sys.argv[2])
for i in range(start, start + 100000):
    db.append([(labels, i, float(i))])
    # Only now is sample i acknowledged. Tell the parent.
    sys.stdout.write(f"{i}\n")
    sys.stdout.flush()
"""


def test_killed_process_loses_nothing_it_acknowledged(tmp_path):
    """Write with fsync on the real disk, get killed, four times over."""
    path = str(tmp_path / "db")
    env = {**os.environ, "PYTHONPATH": os.pathsep.join(sys.path)}
    acked = -1
    for _round in range(4):
        child = subprocess.Popen(
            [sys.executable, "-c", CHILD, path, str(acked + 1)],
            stdout=subprocess.PIPE,
            env=env,
            text=True,
        )
        try:
            target = acked + 150
            while acked < target:
                line = child.stdout.readline()
                assert line, "the child stopped early"
                acked = int(line)
        finally:
            child.kill()  # SIGKILL on POSIX, TerminateProcess on Windows
            # Lines the child printed before dying were acknowledged too.
            for line in child.stdout:
                if line.endswith("\n"):
                    acked = max(acked, int(line))
            child.wait()
            child.stdout.close()
        with DB.open(path, Options(read_only=True)) as db:
            ts, vs = dump(db)[lab("kill_test")]
            # Everything acknowledged is there; at most one unacknowledged
            # sample (written but not yet reported) may be there too.
            assert ts[: acked + 1] == list(range(acked + 1))
            assert len(ts) in (acked + 1, acked + 2)
            assert vs == bits([float(t) for t in ts])
            acked = len(ts) - 1
    with DB.open(path) as db:
        assert len(db.stats()["blocks"]) > 0
