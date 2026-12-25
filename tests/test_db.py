from __future__ import annotations

import math
import os
import random
import sys
import threading

import pytest

from chronodb.db import DB, Options, pack_chunks
from chronodb.errors import ChronoError, CorruptionError, LockedError, UsageError
from chronodb.fs import MemFileSystem
from chronodb.gorilla import DOD_MAX, decode_chunk
from chronodb.labels import Matcher

from .conftest import bits, dump, lab

A = lab("cpu", host="a", zone="eu")
B = lab("cpu", host="b", zone="us")
C = lab("mem", host="a")


def fill(db, n=300, step=37, series=(A, B)):
    """Write n rounds; return {labels: (timestamps, value bits)} as a model."""
    model = {s: ([], []) for s in series}
    for i in range(n):
        t = i * step
        batch = []
        for k, s in enumerate(series):
            v = float(i * (k + 1)) + 0.25
            batch.append((s, t, v))
            model[s][0].append(t)
            model[s][1].append(v)
        assert db.append(batch).accepted == len(series)
    return {s: (ts, bits(vs)) for s, (ts, vs) in model.items()}


# --- the write path ---------------------------------------------------------------


def test_append_and_read_back(db):
    model = fill(db)
    assert dump(db) == model
    stats = db.stats()
    assert stats["samples"] == 600 and stats["series"] == 2
    assert len(stats["blocks"]) >= 2 and stats["head"]["samples"] > 0
    assert db.time_range() == (0, 299 * 37)


def test_out_of_order_duplicates_and_too_old(db):
    assert db.append([(A, 100, 1.0), (A, 200, 2.0)]).accepted == 2
    r = db.append([(A, 200, 2.0), (A, 200, 9.0), (A, 150, 1.0), (A, 300, 3.0)])
    assert (r.accepted, r.duplicate, r.out_of_order, r.too_old) == (1, 1, 2, 0)
    # Inside one batch the rule is the same.
    r = db.append([(B, 10, 1.0), (B, 5, 1.0), (B, 10, 1.0), (B, 11, math.nan), (B, 11, math.nan)])
    assert (r.accepted, r.duplicate, r.out_of_order) == (2, 2, 1)
    db.flush()
    r = db.append([(C, 250, 1.0), (C, 301, 1.0), (A, 300, 3.0)])
    # A repeat of a sample that is already in a block counts as too old:
    # the head no longer remembers that series' last value.
    assert (r.accepted, r.too_old, r.duplicate) == (1, 2, 0)
    assert r.rejected == 2
    assert dump(db)[A][0] == [100, 200, 300]
    assert dump(db)[C][0] == [301]


def test_a_batch_of_only_refused_samples_writes_nothing(db, memfs):
    db.append([(A, 100, 1.0)])
    before = memfs.ops
    assert db.append([(A, 50, 1.0)]).accepted == 0
    assert db.append([]).accepted == 0
    assert memfs.ops == before


@pytest.mark.parametrize(
    "sample",
    [(A, 1.5, 1.0), (A, "1", 1.0), (A, 2**63, 1.0), (A, True, 1.0), (A, 1, "x"), (A, 1, None),
     ((("b", "1"), ("a", "2")), 1, 1.0), ((), 1, 1.0), ((("a", ""),), 1, 1.0)],
)  # fmt: skip
def test_wrong_input_raises_and_writes_nothing(db, sample):
    with pytest.raises(ValueError):  # noqa: PT011
        db.append([(B, 1, 1.0), sample])
    assert dump(db) == {}


def test_integers_are_accepted_as_values(db):
    db.append([(A, 1, 5)])
    db.add("mem", {"host": "z"}, 2, 7)
    assert dump(db)[A] == ([1], bits([5.0]))
    assert len(db.series()) == 2


def test_special_values_survive_blocks_and_reopen(memfs, small_options):
    values = [math.nan, math.inf, -math.inf, -0.0, 0.0, 5e-324, 1.7976931348623157e308]
    with DB.open(fs=memfs, options=small_options) as db:
        for i, v in enumerate(values * 40):
            db.append([(A, i * 50, v)])
        want = dump(db)
        assert want[A][1] == bits(values * 40)
    with DB.open(fs=memfs) as db:
        assert dump(db) == want


def test_chunks_are_cut_at_the_size_limit_the_block_boundary_and_on_huge_jumps():
    fs = MemFileSystem()
    with DB.open(fs=fs, options=Options(block_range=10**12, max_chunk_samples=5)) as db:
        for t in [0, 1, 2, 3, 4, 5, 6]:  # limit of 5
            db.append([(A, t, 1.0)])
        db.append([(A, 7 + DOD_MAX + 1, 1.0)])  # a step too big for the codec
        db.append([(B, 10**12 - 1, 1.0), (B, 10**12, 1.0)])  # crosses a block boundary
        series = {s.labels: s for s in db._series.values()}
        assert [c[2] for c in series[A].chunks] == [5, 2]
        assert series[A].ts == [7 + DOD_MAX + 1]
        assert [c[2] for c in series[B].chunks] == [1]
        assert dump(db)[A][0] == [0, 1, 2, 3, 4, 5, 6, 7 + DOD_MAX + 1]


def test_negative_times_and_a_long_quiet_period(db):
    db.append([(A, -5000, 1.0), (A, -4999, 2.0)])
    db.append([(A, 10**13, 3.0)])  # centuries later, in milliseconds
    db.append([(A, 10**13 + 1, 4.0)])
    assert dump(db)[A][0] == [-5000, -4999, 10**13, 10**13 + 1]
    blocks = db.stats()["blocks"]
    assert blocks[0]["min_time"] == -5000 and blocks[0]["max_time"] == -4999


# --- head -> blocks ------------------------------------------------------------------


def test_head_is_flushed_one_block_range_at_a_time():
    fs = MemFileSystem()
    with DB.open(fs=fs, options=Options(block_range=1000, auto_compact=False)) as db:
        for t in range(0, 1499, 10):
            db.append([(A, t, 1.0)])
        assert db.stats()["blocks"] == []  # the head spans less than 1.5 ranges
        db.append([(A, 1500, 1.0)])
        (block,) = db.stats()["blocks"]
        assert (block["min_time"], block["max_time"], block["samples"]) == (0, 990, 100)
        assert db.stats()["head"]["samples"] == 51
        # The log was trimmed to a checkpoint of what is still in memory.
        assert db.stats()["wal"]["bytes"] < 51 * 20 + 200


def test_series_with_nothing_left_in_memory_are_forgotten(db):
    db.append([(C, 0, 1.0)])
    fill(db, n=100)
    assert C not in db._series
    assert C in db.series()
    assert db.append([(C, 5000, 2.0)]).accepted == 1
    assert dump(db)[C] == ([0, 5000], bits([1.0, 2.0]))


def test_explicit_flush_empties_the_head(db):
    model = fill(db, n=50)
    db.flush()
    stats = db.stats()
    assert stats["head"]["samples"] == 0 and stats["block_samples"] == 100
    assert dump(db) == model
    db.flush()  # nothing to do
    assert db.append([(A, 49 * 37, 0.0)]).too_old == 1


# --- compaction -------------------------------------------------------------------------


def test_compaction_merges_blocks_and_keeps_every_sample():
    fs = MemFileSystem()
    options = Options(block_range=1000, max_chunk_samples=10, auto_compact=False)
    with DB.open(fs=fs, options=options) as db:
        model = fill(db, n=1000)
        before = db.stats()
        assert all(b["level"] == 0 for b in before["blocks"])
        merges = db.compact()
        after = db.stats()
        assert merges > 0
        assert len(after["blocks"]) < len(before["blocks"])
        assert after["block_samples"] == before["block_samples"]
        assert max(b["level"] for b in after["blocks"]) == 3
        assert dump(db) == model
        assert db.compact() == 0
    with DB.open(fs=fs) as db:
        assert dump(db) == model
        assert len(db.stats()["blocks"]) == len(after["blocks"])
    assert not [p for p in fs.tree() if ".del" in p or ".tmp" in p]


def test_compaction_repacks_small_chunks_into_full_ones():
    fs = MemFileSystem()
    # 5 samples per block range, so head blocks hold 5-sample chunks.
    options = Options(block_range=1000, max_chunk_samples=120, auto_compact=False)
    with DB.open(fs=fs, options=options) as db:
        for t in range(0, 60_000, 200):
            db.append([(A, t, float(t % 7))])
        before = db.stats()
        db.compact()
        after = db.stats()
        assert before["block_bytes"] > 2 * after["block_bytes"]
        merged = [b for b in after["blocks"] if b["level"] == 3]
        assert merged and merged[0]["samples"] / merged[0]["chunks"] > 50


def test_compaction_waits_until_a_window_is_complete():
    fs = MemFileSystem()
    with DB.open(fs=fs, options=Options(block_range=1000, auto_compact=False)) as db:
        for t in range(0, 2900, 100):  # all inside the first 3000 ms window
            db.append([(A, t, 1.0)])
        db.flush()
        assert len(db.stats()["blocks"]) == 3
        assert db.compact() == 0  # more data for [0, 3000) could still arrive
        db.append([(A, 2950, 1.0), (A, 3000, 1.0)])
        db.flush()
        assert db.compact() >= 1
        assert db.stats()["blocks"][0]["samples"] == 30


def test_pack_chunks():
    ts = list(range(0, 2500, 10))
    packed = pack_chunks(ts, [1.0] * 250, 100)
    assert [c[2] for c in packed] == [100, 100, 50]
    assert [c[:2] for c in packed] == [(0, 990), (1000, 1990), (2000, 2490)]
    assert sum((decode_chunk(c[3])[0] for c in packed), []) == ts
    jumpy = [0, 1, 2, 2 + DOD_MAX + 5, 2 + DOD_MAX + 6]
    assert [c[2] for c in pack_chunks(jumpy, [0.0] * 5, 100)] == [3, 2]
    assert pack_chunks([], [], 10) == []


# --- retention -----------------------------------------------------------------------------


def test_retention_deletes_whole_old_blocks():
    fs = MemFileSystem()
    options = Options(block_range=1000, retention=5000, compaction_levels=0)
    with DB.open(fs=fs, options=options) as db:
        fill(db, n=1000, step=20, series=(A,))  # 20 seconds of data
        stats = db.stats()
        assert stats["counters"]["blocks_deleted_by_retention"] > 0
        oldest = stats["min_time"]
        newest = stats["max_time"]
        assert newest - 5000 - 1000 <= oldest <= newest - 5000 + 1000
        assert dump(db)[A][0][-1] == 999 * 20
    with DB.open(fs=fs, options=Options(retention=5000)) as db:
        assert db.stats()["min_time"] == oldest
    assert not [p for p in fs.tree() if ".del" in p]


def test_retention_never_deletes_the_newest_block():
    fs = MemFileSystem()
    with DB.open(fs=fs, options=Options(block_range=1000, retention=1)) as db:
        db.append([(A, 0, 1.0), (A, 10, 2.0)])
        db.flush()
        db.compact()
        assert len(db.stats()["blocks"]) == 1
        # Because that block is still there, its samples cannot be re-added.
        assert db.append([(A, 5, 1.0)]).too_old == 1


# --- reading ------------------------------------------------------------------------------------


def test_select_by_time_and_matchers(db):
    model = fill(db, n=300, series=(A, B, C))
    for lo, hi in [(0, 0), (-10, 5), (1000, 2000), (37, 37), (38, 73), (5000, 10**9), (10**9, 10**10),
                   (2000, 1000)]:  # fmt: skip
        got = {labels: ts for labels, ts, _ in db.select([], lo, hi)}
        want = {s: [t for t in ts if lo <= t <= hi] for s, (ts, _) in model.items()}
        assert got == {s: ts for s, ts in want.items() if ts}
    names = lambda ms: [labels for labels, _, _ in db.select(ms)]  # noqa: E731
    assert names([Matcher("host", "=", "a")]) == [A, C]
    assert names([Matcher("host", "=", "a"), Matcher("__name__", "=", "cpu")]) == [A]
    assert names([Matcher("zone", "=~", "eu|us")]) == [A, B]
    assert names([Matcher("zone", "=", "")]) == [C]
    assert names([Matcher("host", "=", "nobody")]) == []
    assert db.series([Matcher("__name__", "=", "cpu")]) == [A, B]
    assert db.label_values("host") == ["a", "b"]
    assert db.label_values("nope") == []


def test_reads_are_the_same_with_and_without_the_cache():
    results = []
    for cache in (0, 2, 4096):
        fs = MemFileSystem()
        options = Options(block_range=1000, max_chunk_samples=10, chunk_cache=cache)
        with DB.open(fs=fs, options=options) as db:
            fill(db)
            first = dump(db)
            assert dump(db) == first
            results.append(first)
            if cache == 4096:
                assert db.counters["chunk_cache_hits"] > 0
            assert len(db._cache) <= cache
    assert results[0] == results[1] == results[2]


def test_empty_database(db):
    assert db.select([]) == []
    assert db.series() == []
    assert db.time_range() is None
    stats = db.stats()
    assert stats["samples"] == 0 and stats["block_bytes_per_sample"] is None
    db.flush()
    assert db.compact() == 0


# --- opening, closing, options ----------------------------------------------------------------------


def test_settings_are_stored_and_cannot_be_changed(memfs):
    DB.open(fs=memfs, options=Options(block_range=5000, max_chunk_samples=7)).close()
    with DB.open(fs=memfs) as db:
        assert (db.block_range, db.max_chunk_samples) == (5000, 7)
    with pytest.raises(UsageError, match="created with block range 5000"):
        DB.open(fs=memfs, options=Options(block_range=6000))
    with pytest.raises(UsageError, match="created with chunk size 7"):
        DB.open(fs=memfs, options=Options(max_chunk_samples=8))
    DB.open(fs=memfs, options=Options(block_range=5000)).close()  # same value is fine


@pytest.mark.parametrize(
    "options",
    [Options(block_range=1), Options(block_range=0), Options(max_chunk_samples=0),
     Options(max_chunk_samples=70_000), Options(retention=-1), Options(wal_segment_bytes=10),
     Options(compaction_levels=-1), Options(compaction_levels=99), Options(chunk_cache=-1)],
)  # fmt: skip
def test_bad_options(options):
    with pytest.raises(UsageError):
        DB.open(fs=MemFileSystem(), options=options)


def test_closed_and_read_only(memfs, small_options):
    db = DB.open(fs=memfs, options=small_options)
    fill(db, n=50)
    want = dump(db)
    db.close()
    db.close()
    for call in (lambda: db.append([(A, 10**6, 1.0)]), lambda: db.select([]), db.flush, db.stats):
        with pytest.raises(ChronoError, match="closed"):
            call()
    files = {p: memfs.read(p) for p in memfs.tree()}
    with DB.open(fs=memfs, options=Options(read_only=True)) as ro:
        assert dump(ro) == want
        for call in (lambda: ro.append([(A, 10**6, 1.0)]), ro.flush, ro.compact):
            with pytest.raises(ChronoError, match="read-only"):
                call()
    assert {p: memfs.read(p) for p in memfs.tree()} == files  # nothing was touched


def test_one_directory_one_database_object(memfs):
    db = DB.open(fs=memfs)
    with pytest.raises(LockedError):
        DB.open(fs=memfs)
    db.close()
    DB.open(fs=memfs).close()


def test_corrupt_settings_file(memfs):
    DB.open(fs=memfs).close()
    for raw in [b"", b"{}", b"[1]", b'{"format_version":1,"block_range_ms":"x","max_chunk_samples":1}',
                b'{"format_version":1,"block_range_ms":0,"max_chunk_samples":1}', b"\xff"]:  # fmt: skip
        f = memfs.create("chronodb.json")
        f.write(raw)
        f.close()
        with pytest.raises(CorruptionError, match="not a valid chronodb settings file"):
            DB.open(fs=memfs)
    f = memfs.create("chronodb.json")
    f.write(b'{"format_version":9,"block_range_ms":1000,"max_chunk_samples":10}')
    f.close()
    with pytest.raises(ChronoError, match="format 9 is not supported"):
        DB.open(fs=memfs)


def test_overlapping_blocks_are_refused(memfs, small_options):
    with DB.open(fs=memfs, options=small_options) as db:
        fill(db, n=100)
    names = memfs.listdir("blocks")
    # Forge a second block with the same time range as the first.
    import json

    meta = json.loads(memfs.read(f"blocks/{names[0]}/meta.json"))
    meta["id"] = 9999
    meta["sources"] = []
    memfs.mkdir("blocks/b0000009999")
    for part in ("chunks", "index"):
        f = memfs.create(f"blocks/b0000009999/{part}")
        f.write(memfs.read(f"blocks/{names[0]}/{part}"))
        f.close()
    f = memfs.create("blocks/b0000009999/meta.json")
    f.write(json.dumps(meta).encode())
    f.close()
    with pytest.raises(CorruptionError, match="overlap in time"):
        DB.open(fs=memfs)


def test_unknown_files_are_left_alone(memfs, small_options):
    with DB.open(fs=memfs, options=small_options) as db:
        fill(db, n=100)
    for path in ("blocks/notes.txt", "wal/README", "stray"):
        f = memfs.create(path)
        f.write(b"mine")
        f.close()
    with DB.open(fs=memfs) as db:
        fill_more = db.append([(A, 10**6, 1.0)])
        assert fill_more.accepted == 1
        db.flush()
    for path in ("blocks/notes.txt", "wal/README", "stray"):
        assert memfs.read(path) == b"mine"


# --- the real disk ------------------------------------------------------------------------------------


def test_real_disk_round_trip(tmp_path):
    path = str(tmp_path / "db")
    options = Options(block_range=1000, max_chunk_samples=10, wal_segment_bytes=2048)
    with DB.open(path, options) as db:
        model = fill(db, n=400)
        assert len(db.stats()["blocks"]) > 1
    assert sorted(os.listdir(path)) == ["LOCK", "blocks", "chronodb.json", "wal"]
    with DB.open(path) as db:
        assert dump(db) == model
        with pytest.raises(LockedError, match="in use by another process"):
            DB.open(path)
        db.flush()
        db.compact()
        assert dump(db) == model
    with DB.open(path, Options(read_only=True)) as db:
        assert dump(db) == model


def test_real_disk_refuses_wrong_places(tmp_path):
    a_file = tmp_path / "file"
    a_file.write_text("x", encoding="utf-8")
    with pytest.raises(ChronoError, match="is a file, not a database directory"):
        DB.open(str(a_file))
    other = tmp_path / "photos"
    other.mkdir()
    (other / "cat.jpg").write_bytes(b"x")
    with pytest.raises(ChronoError, match="not empty and is not a chronodb database"):
        DB.open(str(other))
    assert sorted(os.listdir(other)) == ["cat.jpg"]
    with pytest.raises(ChronoError, match="no chronodb database at"):
        DB.open(str(tmp_path / "missing"), Options(read_only=True))
    with pytest.raises(ChronoError, match="no chronodb database at"):
        DB.open(str(tmp_path / "missing2"), create=False)
    assert not (tmp_path / "missing").exists() and not (tmp_path / "missing2").exists()
    with pytest.raises(UsageError):
        DB.open()
    empty = tmp_path / "empty"
    empty.mkdir()
    DB.open(str(empty)).close()  # an empty directory is fine
    # So is what a crash during the very first open leaves behind.
    half = tmp_path / "half"
    (half / "wal").mkdir(parents=True)
    (half / "LOCK").write_bytes(b"")
    (half / "chronodb.json.tmp").write_bytes(b"{")
    with DB.open(str(half)) as db:
        assert db.append([(A, 1, 1.0)]).accepted == 1


@pytest.mark.skipif(
    sys.platform == "win32", reason="chmod does not make a directory read-only on Windows"
)
def test_real_disk_permission_error_is_one_plain_message(tmp_path):
    if os.geteuid() == 0:
        pytest.skip("root ignores file permissions")
    locked = tmp_path / "ro"
    locked.mkdir()
    locked.chmod(0o500)
    try:
        with pytest.raises(ChronoError, match="cannot (open|create)"):
            DB.open(str(locked / "db"))
        with pytest.raises(ChronoError, match="cannot open"):
            DB.open(str(locked))
    finally:
        locked.chmod(0o700)


def test_a_failed_write_poisons_the_handle_but_not_the_data(tmp_path, monkeypatch):
    path = str(tmp_path / "db")
    db = DB.open(path)
    db.append([(A, 1, 1.0)])

    def full_disk(fd):
        raise OSError(28, "No space left on device")

    monkeypatch.setattr(os, "fsync", full_disk)
    with pytest.raises(ChronoError, match="No space left on device"):
        db.append([(A, 2, 2.0)])
    monkeypatch.undo()
    with pytest.raises(ChronoError, match="close and reopen"):
        db.append([(A, 3, 3.0)])
    db.close()
    with DB.open(path) as again:
        assert dump(again)[A][0][0] == 1  # the acknowledged sample is safe


# --- many threads --------------------------------------------------------------------------------------


def test_readers_and_a_writer_at_once(tmp_path):
    options = Options(block_range=500, max_chunk_samples=10, sync=False)
    errors = []
    with DB.open(str(tmp_path / "db"), options) as db:
        stop = threading.Event()

        def reader():
            rng = random.Random(threading.get_ident())
            try:
                while not stop.is_set():
                    lo = rng.randrange(0, 20_000)
                    for _labels, ts, vs in db.select([Matcher("host", "=", "a")], lo, lo + 3000):
                        # Every value was written as float(t); a torn read would break this.
                        assert vs == [float(t) for t in ts]
                        assert ts == sorted(set(ts))
            except Exception as exc:  # noqa: BLE001
                errors.append(exc)

        threads = [threading.Thread(target=reader) for _ in range(4)]
        for t in threads:
            t.start()
        try:
            for t in range(0, 20_000, 5):
                db.append([(A, t, float(t)), (B, t, 0.0)])
        finally:
            stop.set()
            for t in threads:
                t.join()
        assert not errors, errors[0]
        assert len(dump(db)[A][0]) == 4000
        assert db.counters["compactions"] > 0
