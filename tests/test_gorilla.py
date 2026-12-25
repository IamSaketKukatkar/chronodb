from __future__ import annotations

import math
import random
import struct

import pytest

from chronodb import codectest, faults
from chronodb import gorilla as g
from chronodb.errors import CorruptionError

from .conftest import bits


def roundtrip(ts, vs):
    data = g.encode_chunk(ts, vs)
    back_ts, back_vs = g.decode_chunk(data)
    assert back_ts == ts
    assert bits(back_vs) == bits(vs)
    return data


def test_single_sample_is_header_only():
    data = roundtrip([1_700_000_000_000], [42.5])
    assert len(data) == 18
    assert g.chunk_count(data) == 1


def test_regular_series_of_one_value_costs_two_bits_per_sample():
    n = 1000
    data = roundtrip([60 * i for i in range(n)], [7.0] * n)
    # 144 header bits, 9 bits for the first delta (60 fits the 7-bit bucket),
    # then 1 timestamp bit + 1 value bit for every sample.
    assert len(data) * 8 - 144 - 9 - (n - 1) - (n - 2) < 8


def test_known_bytes_do_not_change():
    """The on-disk format: if this fails, old databases can no longer be read."""
    data = g.encode_chunk([1000, 1060, 1120, 1181], [12.0, 12.0, 24.0, 15.5])
    assert data.hex() == (
        "0004"  # four samples
        "00000000000003e8"  # first timestamp 1000
        "4028000000000000"  # 12.0
        # 10 1111011   delta of deltas +60 in the 7-bit bucket (60 + 63)
        # 0            value unchanged
        # 0            delta of deltas 0
        # 11 01011 000001 1    new window: 11 leading zeros, 1 bit, that bit
        # 10 1000000   delta of deltas +1
        # 11 01011 000101 10111   new window: 11 leading zeros, 5 bits
        "bd9ac1d0358b70"
    )


@pytest.mark.parametrize(
    ("dod", "expected_bits"),
    [
        (0, 1),
        (1, 9),
        (-63, 9),
        (64, 9),
        (-64, 12),
        (65, 12),
        (-255, 12),
        (256, 12),
        (-256, 16),
        (257, 16),
        (-2047, 16),
        (2048, 16),
        (-2048, 36),
        (2049, 36),
        (g.DOD_MAX, 36),
        (g.DOD_MIN, 36),
    ],
)
def test_every_timestamp_bucket_edge(dod, expected_bits):
    # Three samples: the third one's delta of deltas is exactly ``dod``.
    base = 1_000_000
    ts = [0, base, 2 * base + dod]
    stats = [0] * g.STATS_LEN
    data = g.encode_chunk(ts, [1.0, 1.0, 1.0], stats)
    assert g.decode_chunk(data)[0] == ts
    first_delta_bits = 36  # a million is past the 12-bit bucket
    assert stats[g.ST_TS_BITS] == first_delta_bits + expected_bits


def test_step_too_big_for_32_bits_is_refused_not_mangled():
    with pytest.raises(ValueError, match="does not fit in 32 bits"):
        g.encode_chunk([0, 1, 2 + g.DOD_MAX + 1], [0.0, 0.0, 0.0])
    assert g.fits(0, g.DOD_MAX)
    assert not g.fits(0, g.DOD_MAX + 1)
    assert g.fits(10, 10 + g.DOD_MIN)
    assert not g.fits(10, 9 + g.DOD_MIN)


SPECIAL = [
    0.0,
    -0.0,
    math.inf,
    -math.inf,
    math.nan,
    5e-324,
    2.2250738585072014e-308,
    1.7976931348623157e308,
    -1.7976931348623157e308,
    1.0,
    math.pi,
]


def test_special_floats_keep_their_exact_bits():
    vs = (
        SPECIAL
        + list(reversed(SPECIAL))
        + [x for pair in zip(SPECIAL, SPECIAL, strict=True) for x in pair]
    )
    roundtrip(list(range(len(vs))), vs)


def test_every_nan_payload_survives():
    patterns = [0x7FF8000000000001, 0x7FF0000000000001, 0xFFF8DEADBEEF0001, 0x7FFFFFFFFFFFFFFF]
    vs = [struct.unpack(">d", struct.pack(">Q", p))[0] for p in patterns]
    data = g.encode_chunk([1, 2, 3, 4], vs)
    assert bits(g.decode_chunk(data)[1]) == patterns


def test_xor_with_64_meaningful_bits():
    # 0x7ff... ^ 0x800...: every bit differs, so the length field must say 64.
    a = struct.unpack(">d", struct.pack(">Q", 0x7FFFFFFFFFFFFFFF))[0]
    b = struct.unpack(">d", struct.pack(">Q", 0x8000000000000000))[0]
    roundtrip([0, 1, 2, 3], [a, b, a, b])


def test_xor_with_more_than_31_leading_zeros():
    # Values that differ only in the lowest bit: 63 leading zeros, capped at 31.
    a = struct.unpack(">d", struct.pack(">Q", 0x4000000000000000))[0]
    b = struct.unpack(">d", struct.pack(">Q", 0x4000000000000001))[0]
    roundtrip([0, 1, 2], [a, b, a])


def test_window_reuse_needs_both_ends_to_fit():
    # Second XOR has fewer trailing zeros than the first: reuse would cut bits off.
    vs = [1.0, 3.0, 3.0000000000000004, 1.0]
    roundtrip([0, 1, 2, 3], vs)


def test_negative_and_extreme_timestamps():
    roundtrip([g.INT64_MIN, g.INT64_MIN + 5, g.INT64_MIN + 10], [1.0, 2.0, 3.0])
    roundtrip([g.INT64_MAX - 10, g.INT64_MAX - 5, g.INT64_MAX], [1.0, 2.0, 3.0])
    roundtrip([-5, -3, 0, 4], [1.0, 2.0, 3.0, 4.0])


def test_timestamps_need_not_increase():
    roundtrip([100, 50, 75, 75, 0], [1.0, 2.0, 3.0, 4.0, 5.0])


def test_largest_chunk():
    n = g.MAX_SAMPLES
    rng = random.Random(7)
    ts = [i * 1000 + rng.randrange(3) for i in range(n)]
    vs = [round(rng.uniform(0, 100), 1) for _ in range(n)]
    data = roundtrip(ts, vs)
    assert g.chunk_count(data) == n


@pytest.mark.parametrize(
    ("ts", "vs", "message"),
    [
        ([], [], "at least one sample"),
        ([1, 2], [1.0], "differ in length"),
        (list(range(g.MAX_SAMPLES + 1)), [0.0] * (g.MAX_SAMPLES + 1), "at most 65535"),
        ([g.INT64_MAX + 1], [0.0], "does not fit in 64 bits"),
    ],
)
def test_bad_input_is_rejected(ts, vs, message):
    with pytest.raises(ValueError, match=message):
        g.encode_chunk(ts, vs)


def test_statistics_add_up_to_the_output_size():
    rng = random.Random(3)
    for _ in range(200):
        ts, vs = codectest.make_chunk(rng)
        stats = [0] * g.STATS_LEN
        try:
            data = g.encode_chunk(ts, vs, stats)
        except ValueError:
            continue  # a step too big for one chunk; the engine splits those
        total = stats[g.ST_HEADER_BITS] + stats[g.ST_TS_BITS] + stats[g.ST_VAL_BITS]
        assert (total + 7) // 8 == len(data) == stats[g.ST_BYTES]
        assert stats[g.ST_SAMPLES] == len(ts)
        classes = sum(stats[g.ST_DOD_ZERO : g.ST_DOD_32 + 1])
        assert classes == len(ts) - 1
        assert stats[g.ST_XOR_ZERO] + stats[g.ST_XOR_REUSE] + stats[g.ST_XOR_NEW] == len(ts) - 1


def test_random_round_trips():
    report = codectest.run(range(40))
    assert not report["failed"], report["failures"]
    assert report["samples"] > 50_000


# --- damaged input ----------------------------------------------------------


def sample_chunk():
    rng = random.Random(11)
    ts = [1000 * i + rng.choice([0, 0, 0, 1, 70, 300, 5000]) for i in range(200)]
    vs = [rng.choice([1.0, 2.5, rng.random()]) for _ in range(200)]
    return g.encode_chunk(ts, vs), ts, vs


def test_every_truncation_is_detected():
    data, _, _ = sample_chunk()
    for cut in range(len(data)):
        with pytest.raises(CorruptionError):
            g.decode_chunk(data[:cut])


def test_trailing_bytes_are_detected():
    data, _, _ = sample_chunk()
    with pytest.raises(CorruptionError, match="unexpected bytes"):
        g.decode_chunk(data + b"\x00")
    with pytest.raises(CorruptionError, match="unexpected bytes"):
        g.decode_chunk(g.encode_chunk([1], [1.0]) + b"\x00")


def test_zero_count_is_detected():
    with pytest.raises(CorruptionError, match="zero samples"):
        g.decode_chunk(b"\x00" * 18)
    with pytest.raises(CorruptionError):
        g.chunk_count(b"\x00")


def test_garbage_never_raises_anything_but_corruption():
    """A decoder fed random bytes must fail cleanly or return something."""
    rng = random.Random(5)
    data, _, _ = sample_chunk()
    for _ in range(3000):
        blob = bytearray(data[: rng.randrange(18, len(data) + 1)])
        for _ in range(rng.randrange(1, 4)):
            blob[rng.randrange(len(blob))] ^= 1 << rng.randrange(8)
        try:
            ts, vs = g.decode_chunk(bytes(blob))
        except CorruptionError:
            continue
        assert len(ts) == len(vs) >= 1
        assert all(g.INT64_MIN <= t <= g.INT64_MAX for t in ts)
    for _ in range(500):
        try:
            g.decode_chunk(rng.randbytes(rng.randrange(0, 80)))
        except CorruptionError:
            pass


# --- the property check must be able to fail ------------------------------------


@pytest.mark.parametrize("bug", ["dod-boundary", "xor-window"])
def test_planted_codec_bugs_are_caught(bug):
    assert not codectest.run(range(20))["failed"]
    report = codectest.run(range(20), bug=bug)
    assert report["failed"]
    assert report["seeds_with_failures"] >= 10


def test_dod_boundary_bug_by_hand():
    ts = [0, 100, 136]  # deltas 100, 36: delta of deltas is exactly -64
    with faults.planted("dod-boundary"):
        broken = g.decode_chunk(g.encode_chunk(ts, [0.0] * 3))[0]
    assert broken != ts
    assert g.decode_chunk(g.encode_chunk(ts, [0.0] * 3))[0] == ts
