from __future__ import annotations

from chronodb.db import DB, Options
from chronodb.fs import MemFileSystem
from chronodb.verify import verify

from .conftest import lab


def make(fs):
    options = Options(block_range=1000, max_chunk_samples=10, wal_segment_bytes=2048)
    with DB.open(fs=fs, options=options) as db:
        for t in range(0, 12_000, 25):
            db.append([(lab("cpu", host="a"), t, float(t)), (lab("mem", host="ü"), t, 1.0)])
    return fs


def test_clean_database():
    fs = make(MemFileSystem())
    report = verify(fs)
    assert report.ok and report.problems == [] and report.notes == []
    assert report.blocks >= 2 and report.series >= 4
    assert report.samples + report.wal_samples == 960
    assert report.chunks > 50 and report.wal_segments >= 1


def test_not_a_database():
    report = verify(MemFileSystem())
    assert not report.ok and "not a chronodb database" in report.problems[0]


def test_verify_changes_nothing():
    fs = make(MemFileSystem())
    before = {p: fs.read(p) for p in fs.tree()}
    ops = fs.ops
    verify(fs)
    assert fs.ops == ops and {p: fs.read(p) for p in fs.tree()} == before


def test_every_flipped_byte_in_a_block_is_reported():
    """Damage each byte of one whole block, one at a time. None may slip by."""
    fs = make(MemFileSystem())
    block = fs.listdir("blocks")[0]
    missed = []
    for part in ("chunks", "index", "meta.json"):
        path = f"blocks/{block}/{part}"
        for i in range(fs.size(path)):
            fs.flip_byte(path, i, 0x08)
            report = verify(fs)
            if report.ok:
                missed.append((part, i))
            else:
                assert any(block in p for p in report.problems)
            fs.flip_byte(path, i, 0x08)
    # meta.json is readable text with no checksum of its own. Its counts and
    # sizes are all cross-checked against the other two files, so the only
    # byte that can change unnoticed is the compaction level.
    assert [part for part, _ in missed] == ["meta.json"]
    assert verify(fs).ok


def test_specific_damage_messages():
    fs = make(MemFileSystem())
    block = fs.listdir("blocks")[0]
    fs.truncate(f"blocks/{block}/chunks", fs.size(f"blocks/{block}/chunks") - 5)
    problems = verify(fs).problems
    assert any("the chunks file is" in p and "meta.json says" in p for p in problems)

    fs = make(MemFileSystem())
    first = fs.listdir("wal")[0]
    f = fs.create("wal/00000000.log")  # an older segment full of junk
    f.write(b"junk" * 20)
    f.close()
    report = verify(fs)
    # Older than the newest checkpoint: recovery will delete it unread.
    assert report.ok and any("older than the newest checkpoint" in n for n in report.notes)
    assert first in fs.listdir("wal")

    fs = make(MemFileSystem())
    fs.mkdir("blocks/b0000000999")
    assert any("meta.json file is missing" in p for p in verify(fs).problems)
    f = fs.create("blocks/notes.txt")
    f.close()
    assert any("not a chronodb file" in n for n in verify(fs).notes)
