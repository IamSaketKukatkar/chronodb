from __future__ import annotations

import math

import pytest

from chronodb import wal
from chronodb.fs import MemFileSystem

from .conftest import bits, lab

A = lab("cpu", host="a")
B = lab("température", ville="Zürich 🚀")


def build_segment(records, flags=0):
    return wal.encode_header(flags) + b"".join(wal.encode_record(s, x) for s, x in records)


RECORDS = [
    ([(1, A), (2, B)], [(1, 1000, 1.5), (2, 1000, -0.0)]),
    ([], [(1, 2000, math.inf), (2, -5, 5e-324)]),
    ([(3, lab("empty"))], []),
    ([], [(3, 2**62, 1.0)] * 50),
]


def test_record_round_trip():
    scan = wal.scan_segment(build_segment(RECORDS), "x.log")
    assert scan.error is None
    assert not scan.is_checkpoint
    assert [(s, [(r, t, bits([v])) for r, t, v in x]) for s, x in scan.records] == [
        (s, [(r, t, bits([v])) for r, t, v in x]) for s, x in RECORDS
    ]
    assert scan.valid_bytes == scan.size


def test_nan_bits_survive_the_log():
    import struct

    odd_nan = struct.unpack(">d", struct.pack(">Q", 0x7FF0000000000ABC))[0]
    scan = wal.scan_segment(build_segment([([(1, A)], [(1, 5, odd_nan)])]), "x.log")
    assert bits([scan.records[0][1][0][2]]) == [0x7FF0000000000ABC]


def test_every_truncation_yields_a_clean_prefix():
    """Cut the file at every length: we get whole records only, never junk."""
    data = build_segment(RECORDS)
    boundaries = [wal.HEADER_SIZE]
    for s, x in RECORDS:
        boundaries.append(boundaries[-1] + len(wal.encode_record(s, x)))
    for cut in range(len(data) + 1):
        scan = wal.scan_segment(data[:cut], "x.log")
        whole = sum(1 for b in boundaries[1:] if b <= cut)
        assert len(scan.records) == whole
        if cut < wal.HEADER_SIZE:
            assert scan.valid_bytes == 0 and scan.error
        else:
            assert scan.valid_bytes == boundaries[whole]
            assert (scan.error is None) == (cut in boundaries)


def test_every_flipped_byte_is_noticed():
    data = build_segment(RECORDS)
    clean = wal.scan_segment(data, "x.log")
    for i in range(len(data)):
        damaged = bytearray(data)
        damaged[i] ^= 0x40
        scan = wal.scan_segment(bytes(damaged), "x.log")
        assert scan.error is not None, f"flip at byte {i} went unnoticed"
        # Whatever was read before the damage is exactly what was written.
        assert scan.records == clean.records[: len(scan.records)]


def test_absurd_length_does_not_allocate():
    data = wal.encode_header(0) + wal.FRAME.pack(2**32 - 1, 0) + b"x" * 10
    scan = wal.scan_segment(data, "x.log")
    assert "more than the file holds" in scan.error


def test_good_checksum_bad_contents():
    import zlib

    payload = b"\x09" + b"\x00" * 8
    data = wal.encode_header(0) + wal.FRAME.pack(len(payload), zlib.crc32(payload)) + payload
    assert "bad contents" in wal.scan_segment(data, "x.log").error


def test_header_problems():
    assert "cut short" in wal.scan_segment(b"CHRON", "x").error
    assert "damaged" in wal.scan_segment(b"X" * 40, "x").error
    import struct
    import zlib

    body = wal.HEADER.pack(wal.MAGIC, 99, 0)
    future = body + struct.pack(">I", zlib.crc32(body))
    assert "unsupported log version 99" in wal.scan_segment(future, "x").error


def test_segment_names():
    assert wal.segment_name(7) == "00000007.log"
    assert wal.parse_segment_name("00000007.log") == 7
    for bad in ["7.log", "00000007.log.tmp", "0000000a.log", "LOCK", ""]:
        assert wal.parse_segment_name(bad) is None


def test_writer_rotates_and_syncs_the_old_segment_first():
    fs = MemFileSystem()
    fs.mkdir("wal")
    writer = wal.WalWriter(fs, "wal", 1, segment_bytes=1024)
    record = wal.encode_record([], [(1, i, 1.0) for i in range(20)])  # 417 bytes
    for _ in range(6):
        writer.append(record)
    assert fs.listdir("wal") == ["00000001.log", "00000002.log", "00000003.log"]
    assert writer.number == 3
    # Nothing was fsynced by the caller, yet the full segments are durable.
    fs.crash()
    for name in ("00000001.log", "00000002.log"):
        scan = wal.scan_segment(fs.read(f"wal/{name}"), name)
        assert scan.error is None and len(scan.records) == 2


def test_one_oversized_record_still_fits_in_its_own_segment():
    fs = MemFileSystem()
    fs.mkdir("wal")
    writer = wal.WalWriter(fs, "wal", 1, segment_bytes=1024)
    big = wal.encode_record([], [(1, i, 1.0) for i in range(500)])
    writer.append(big)
    writer.append(big)
    writer.sync()
    writer.close()
    assert len(fs.listdir("wal")) == 2
    with pytest.raises(Exception, match="closed"):
        writer.append(big)


def test_checkpoint_is_atomic():
    fs = MemFileSystem()
    fs.mkdir("wal")
    fs.sync_dir("")
    samples = [(1, t, float(t)) for t in range(10_000)]
    wal.write_checkpoint(fs, "wal", 5, [(1, A)], samples)
    scan = wal.scan_segment(fs.read("wal/00000005.log"), "00000005.log")
    assert scan.is_checkpoint and scan.error is None
    assert sum(len(x) for _, x in scan.records) == 10_000
    assert scan.records[0][0] == [(1, A)]
    # The rename was not made durable: after a crash it is all there or absent.
    for seed in range(30):
        fs = MemFileSystem(seed)
        fs.mkdir("wal")
        fs.sync_dir("")
        wal.write_checkpoint(fs, "wal", 5, [(1, A)], samples)
        fs.crash()
        names = fs.listdir("wal")
        if "00000005.log" in names:
            assert wal.scan_segment(fs.read("wal/00000005.log"), "x").error is None
