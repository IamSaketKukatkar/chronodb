"""Property check for the codec: random series must survive a round trip.

Each seed builds chunks out of the cases that break bit-packing code: steps
that sit exactly on the edge of each timestamp bucket, negative and huge
timestamps, repeated values, integers, random bit patterns (every kind of
NaN included), infinities, signed zeros and denormals. Every chunk is
encoded, decoded, and compared bit for bit; the encoder's own bit counts
must also add up to the size of the bytes it produced.
"""

from __future__ import annotations

import random
import time

from chronodb import faults
from chronodb import gorilla as g
from chronodb.db import pack_chunks
from chronodb.errors import CorruptionError

EDGE_STEPS = [0, 0, 0, 1, -1, 63, 64, 65, -62, -63, -64, 255, 256, 257, -254, -255, -256]
EDGE_STEPS += [2047, 2048, 2049, -2046, -2047, -2048, 10**6, -(10**6), g.DOD_MAX, g.DOD_MIN]
SPECIAL = [0.0, -0.0, float("inf"), float("-inf"), float("nan"), 5e-324, 1.7976931348623157e308]


def make_chunk(rng: random.Random) -> tuple[list[int], list[float]]:
    n = rng.choice([1, 1, 2, 3, 7, 60, 120, 121, 500])
    t = rng.choice([0, -1, rng.randrange(-(10**15), 10**15), g.INT64_MIN // 2, 1_700_000_000_000])
    interval = rng.choice([1, 15, 60, 1000, 15_000, 3_600_000])
    style = rng.randrange(6)
    v = rng.choice([0.0, 12.5, 1e9, -3.0, 0.1])
    ts: list[int] = []
    vs: list[float] = []
    delta = interval
    for _ in range(n):
        ts.append(t)
        vs.append(v)
        if rng.random() < 0.25:
            delta += rng.choice(EDGE_STEPS)  # the delta of deltas is this step
        t += delta
        if not g.INT64_MIN <= t <= g.INT64_MAX:
            break
        roll = rng.random()
        if style == 0 or roll < 0.3:
            pass  # unchanged value
        elif style == 1:
            v += 1.0
        elif style == 2:
            v = round(rng.uniform(-100, 100), 2)
        elif style == 3:
            v = g.bits_to_float(rng.getrandbits(64))
        elif style == 4:
            v = rng.choice(SPECIAL)
        else:
            v = float(rng.randrange(-(2**53), 2**53))
    return ts, vs


def run(seeds: range, bug: str | None = None) -> dict:
    started = time.perf_counter()
    chunks = samples = total_bytes = 0
    failures: list[str] = []
    failed_seeds = 0
    with faults.planted(bug):
        for seed in seeds:
            rng = random.Random(seed)
            for _ in range(50):
                ts, vs = make_chunk(rng)
                stats = [0] * g.STATS_LEN
                problem = None
                back_ts: list[int] = []
                back_vs: list[float] = []
                size = 0
                # pack_chunks is what the engine uses: it starts a new chunk
                # where a step is too big for the codec's 32-bit field.
                pieces = pack_chunks(ts, vs, rng.choice([120, 500]))
                for _mint, _maxt, count, data in pieces:
                    again = g.encode_chunk(
                        ts[len(back_ts) : len(back_ts) + count],
                        vs[len(back_ts) : len(back_ts) + count],
                        stats,
                    )
                    size += len(data)
                    try:
                        part_ts, part_vs = g.decode_chunk(data)
                    except CorruptionError as exc:
                        problem = f"decoder rejected the encoder's own output: {exc}"
                        break
                    if again != data:
                        problem = "encoding the same samples twice gave different bytes"
                        break
                    back_ts.extend(part_ts)
                    back_vs.extend(part_vs)
                chunks += len(pieces)
                samples += len(ts)
                total_bytes += size
                bits = stats[g.ST_HEADER_BITS] + stats[g.ST_TS_BITS] + stats[g.ST_VAL_BITS]
                if problem is None:
                    if back_ts != ts:
                        at = next(
                            (
                                i
                                for i, (a, b) in enumerate(zip(ts, back_ts, strict=False))
                                if a != b
                            ),
                            min(len(ts), len(back_ts)),
                        )
                        problem = f"timestamp {at} of {len(ts)} came out different"
                    elif [g.float_to_bits(v) for v in back_vs] != [g.float_to_bits(v) for v in vs]:
                        problem = "a value came out with different bits"
                    elif len(pieces) == 1 and (bits + 7) // 8 != size:
                        problem = "the encoder's bit counts do not add up to its output"
                if problem:
                    failed_seeds += 1
                    if len(failures) < 5:
                        failures.append(f"seed {seed}: {problem}")
                    break
    return {
        "bug": bug or "none",
        "seeds": len(seeds),
        "chunks": chunks,
        "samples": samples,
        "bytes": total_bytes,
        "failures": failures,
        "failed": bool(failures),
        "seeds_with_failures": failed_seeds,
        "seconds": round(time.perf_counter() - started, 2),
    }
