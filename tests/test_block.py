from __future__ import annotations

import json

import pytest

from chronodb.block import Block, BlockMeta, BlockWriter, block_name, decode_index, parse_block_name
from chronodb.errors import CorruptionError
from chronodb.fs import MemFileSystem
from chronodb.gorilla import decode_chunk, encode_chunk
from chronodb.labels import Matcher

from .conftest import lab


def chunk(start, n, step=10, value=1.0):
    ts = [start + i * step for i in range(n)]
    return (ts[0], ts[-1], n, encode_chunk(ts, [value + i for i in range(n)]))


SERIES = [
    (lab("cpu", host="a", zone="eu"), [chunk(0, 5), chunk(100, 3)]),
    (lab("cpu", host="b", zone="eu"), [chunk(20, 4)]),
    (lab("mem", host="a"), [chunk(-50, 2), chunk(0, 1), chunk(500, 7)]),
    (lab("température", ville="Zürich 🚀"), [chunk(7, 1)]),
]


def write(fs, block_id=1, series=SERIES, **finish):
    fs.mkdir("blocks")
    writer = BlockWriter(fs, "blocks", block_id)
    for labels, chunks in series:
        writer.add_series(labels, chunks)
    return writer.finish(**finish)


def test_write_then_read():
    fs = MemFileSystem()
    meta = write(fs, level=2, sources=(4, 5))
    assert (meta.mint, meta.maxt, meta.series, meta.samples, meta.chunks) == (-50, 560, 4, 23, 7)
    assert fs.listdir("blocks") == ["b0000000001"]
    block = Block(fs, "blocks", "b0000000001")
    assert block.meta == meta and meta.level == 2 and meta.sources == (4, 5)
    assert list(block.series) == [labels for labels, _ in SERIES]
    for labels, chunks in SERIES:
        refs = block.series[labels]
        assert [(r.mint, r.maxt, r.count) for r in refs] == [c[:3] for c in chunks]
        assert [block.read_chunk(r) for r in refs] == [c[3] for c in chunks]
        assert decode_chunk(block.read_chunk(refs[0]))[0][0] == chunks[0][0]
    block.close()
    block.close()


def test_a_finished_block_survives_any_crash():
    for seed in range(40):
        fs = MemFileSystem(seed)
        fs.mkdir("blocks")
        fs.sync_dir("")
        write(fs)
        fs.crash()
        assert fs.listdir("blocks") == ["b0000000001"]
        Block(fs, "blocks", "b0000000001").close()


def test_a_crash_while_writing_never_leaves_a_visible_block():
    probe = MemFileSystem()
    probe.mkdir("blocks")
    probe.sync_dir("")
    before = probe.ops
    write(probe)
    total = probe.ops - before
    visible = 0
    for cut in range(1, total + 1):
        fs = MemFileSystem(cut)
        fs.mkdir("blocks")
        fs.sync_dir("")
        fs.crash_at = fs.ops + cut
        with pytest.raises(BaseException):  # noqa: B017, PT011 - PowerCut
            write(fs)
        fs.crash()
        names = fs.listdir("blocks")
        if "b0000000001" in names:
            visible += 1
            Block(fs, "blocks", "b0000000001").close()  # if it is visible, it is whole
        else:
            assert names in ([], ["b0000000001.tmp"])
    assert visible <= 1  # only a cut during the very last directory fsync


def test_postings_select():
    fs = MemFileSystem()
    write(fs)
    block = Block(fs, "blocks", "b0000000001")
    assert block.postings[("host", "a")] == [0, 2]
    assert block.select([Matcher("host", "=", "a")]) == [SERIES[0][0], SERIES[2][0]]
    assert block.select([Matcher("host", "=", "a"), Matcher("zone", "=", "eu")]) == [SERIES[0][0]]
    assert block.select([Matcher("host", "=", "nobody")]) == []
    assert block.select([Matcher("zone", "=", "")]) == [SERIES[2][0], SERIES[3][0]]
    assert block.select([Matcher("__name__", "=~", "c.*|mem")]) == [s[0] for s in SERIES[:3]]
    assert block.select([Matcher("host", "!=", "a"), Matcher("__name__", "=", "cpu")]) == [
        SERIES[1][0]
    ]
    assert len(block.select([])) == 4


def test_series_must_be_added_in_order():
    fs = MemFileSystem()
    fs.mkdir("blocks")
    writer = BlockWriter(fs, "blocks", 1)
    writer.add_series(SERIES[1][0], SERIES[1][1])
    with pytest.raises(ValueError, match="sorted order"):
        writer.add_series(SERIES[0][0], SERIES[0][1])
    with pytest.raises(ValueError, match="sorted order"):
        writer.add_series(SERIES[1][0], SERIES[1][1])
    writer.abort()
    assert fs.listdir("blocks") == []


def test_empty_block_cannot_be_finished():
    fs = MemFileSystem()
    fs.mkdir("blocks")
    writer = BlockWriter(fs, "blocks", 1)
    writer.add_series(SERIES[0][0], [])
    assert writer.empty
    with pytest.raises(ValueError, match="empty block"):
        writer.finish()


def test_every_flipped_index_byte_is_detected():
    fs = MemFileSystem()
    write(fs)
    size = fs.size("blocks/b0000000001/index")
    for i in range(size):
        fs.flip_byte("blocks/b0000000001/index", i, 0x10)
        with pytest.raises(CorruptionError, match="index"):
            Block(fs, "blocks", "b0000000001")
        fs.flip_byte("blocks/b0000000001/index", i, 0x10)
    Block(fs, "blocks", "b0000000001").close()


def test_every_flipped_chunk_byte_is_detected():
    fs = MemFileSystem()
    write(fs)
    path = "blocks/b0000000001/chunks"
    block = Block(fs, "blocks", "b0000000001")
    refs = [r for refs in block.series.values() for r in refs]
    for i in range(12, fs.size(path)):  # skip the 12-byte file header
        fs.flip_byte(path, i, 0x01)
        failures = 0
        for ref in refs:
            try:
                block.read_chunk(ref)
            except CorruptionError as exc:
                failures += 1
                assert "checksum" in str(exc) or "cut short" in str(exc)
        assert failures == 1, f"flip at byte {i}"
        fs.flip_byte(path, i, 0x01)


def test_truncated_chunks_file():
    fs = MemFileSystem()
    write(fs)
    block = Block(fs, "blocks", "b0000000001")
    fs.truncate("blocks/b0000000001/chunks", 40)  # cut while the block is open
    with pytest.raises(CorruptionError, match="cut short"):
        block.read_chunk(block.series[SERIES[2][0]][-1])
    with pytest.raises(CorruptionError, match="the chunks file is 40 bytes, meta.json says"):
        Block(fs, "blocks", "b0000000001")


def test_wrong_chunks_file_header():
    fs = MemFileSystem()
    write(fs)
    fs.flip_byte("blocks/b0000000001/chunks", 3)
    with pytest.raises(CorruptionError, match="not a version-1 chunks file"):
        Block(fs, "blocks", "b0000000001")


@pytest.mark.parametrize("missing", ["meta.json", "index", "chunks"])
def test_missing_file(missing):
    fs = MemFileSystem()
    write(fs)
    fs.remove(f"blocks/b0000000001/{missing}")
    with pytest.raises(CorruptionError, match=f"the {missing} file is missing"):
        Block(fs, "blocks", "b0000000001")


@pytest.mark.parametrize(
    "raw",
    [b"", b"not json", b"[]", b'{"version": 1}', b"\xff\xfe", b'{"version": 2}',
     json.dumps({"version": 1, "id": 1.5, "min_time": 0, "max_time": 1, "series": 1, "samples": 1,
                 "chunks": 1, "level": 0, "sources": [], "chunk_bytes": 1, "index_bytes": 1}).encode(),
     json.dumps({"version": 1, "id": 1, "min_time": 0, "max_time": 1, "series": 1, "samples": 1,
                 "chunks": 1, "level": 0, "sources": ["x"], "chunk_bytes": 1, "index_bytes": 1}).encode()],
)  # fmt: skip
def test_bad_meta(raw):
    with pytest.raises(CorruptionError):
        BlockMeta.from_json(raw, "blocks/x")


def test_meta_must_describe_its_own_directory():
    fs = MemFileSystem()
    write(fs, block_id=1)
    fs.replace("blocks/b0000000001", "blocks/b0000000002")
    with pytest.raises(CorruptionError, match="describes block 1"):
        Block(fs, "blocks", "b0000000002")


def test_index_with_good_checksum_and_bad_contents():
    import struct
    import zlib

    body = struct.pack(">8sI", b"CHRONIDX", 1) + struct.pack(">I", 5)  # claims 5 symbols
    with pytest.raises(CorruptionError, match="bad contents"):
        decode_index(body + struct.pack(">I", zlib.crc32(body)), "x")
    with pytest.raises(CorruptionError, match="cut short"):
        decode_index(b"abc", "x")
    wrong_magic = struct.pack(">8sI", b"SOMETHIN", 1)
    with pytest.raises(CorruptionError, match="not a version-1 index"):
        decode_index(wrong_magic + struct.pack(">I", zlib.crc32(wrong_magic)), "x")


def test_block_names():
    assert block_name(42) == "b0000000042"
    assert parse_block_name("b0000000042") == 42
    for bad in ["b42", "b0000000042.tmp", "x0000000042", "b00000000ab", ""]:
        assert parse_block_name(bad) is None
