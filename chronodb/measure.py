"""Measure how well the codec compresses a series, and where the bits go."""

from __future__ import annotations

from chronodb import gorilla as g
from chronodb.db import pack_chunks
from chronodb.gorilla import decode_chunk, float_to_bits

RAW_BYTES_PER_SAMPLE = 16  # a 64-bit timestamp and a 64-bit float


def new_totals() -> list[int]:
    return [0] * g.STATS_LEN


def measure_series(
    ts: list[int], vs: list[float], chunk_samples: int, totals: list[int], check: bool = True
) -> None:
    """Compress one series in chunks, add the bit counts to ``totals``.

    With ``check`` every chunk is decoded again and compared bit for bit
    with the input; a difference raises ``AssertionError``.
    """
    n = len(ts)
    pos = 0
    for _mint, _maxt, count, data in pack_chunks(ts, vs, chunk_samples):
        chunk_ts = ts[pos : pos + count]
        chunk_vs = vs[pos : pos + count]
        # Encode again with statistics on; the bytes must be identical.
        again = g.encode_chunk(chunk_ts, chunk_vs, totals)
        if again != data:
            raise AssertionError("encoding the same samples twice gave different bytes")
        if check:
            back_ts, back_vs = decode_chunk(data)
            if back_ts != chunk_ts or [float_to_bits(v) for v in back_vs] != [
                float_to_bits(v) for v in chunk_vs
            ]:
                raise AssertionError(f"round trip changed the samples at index {pos}")
        pos += count
    if pos != n:
        raise AssertionError("chunks do not cover the series")


def summarize(totals: list[int]) -> dict:
    """Turn raw bit counts into the numbers people ask about."""
    n = totals[g.ST_SAMPLES]
    if n == 0:
        return {"samples": 0}
    later = n - totals[g.ST_CHUNKS]  # samples that are not the first of their chunk
    share = (lambda count: round(100.0 * count / later, 2)) if later else (lambda count: 0.0)
    xor_reuse, xor_new = totals[g.ST_XOR_REUSE], totals[g.ST_XOR_NEW]
    return {
        "samples": n,
        "chunks": totals[g.ST_CHUNKS],
        "bytes": totals[g.ST_BYTES],
        "bytes_per_sample": totals[g.ST_BYTES] / n,
        "compression_ratio": RAW_BYTES_PER_SAMPLE * n / totals[g.ST_BYTES],
        "timestamp_bits_per_sample": totals[g.ST_TS_BITS] / n,
        "value_bits_per_sample": totals[g.ST_VAL_BITS] / n,
        "header_bits_per_sample": totals[g.ST_HEADER_BITS] / n,
        "timestamps_pct": {
            "1 bit (on schedule)": share(totals[g.ST_DOD_ZERO]),
            "9 bits": share(totals[g.ST_DOD_7]),
            "12 bits": share(totals[g.ST_DOD_9]),
            "16 bits": share(totals[g.ST_DOD_12]),
            "36 bits": share(totals[g.ST_DOD_32]),
        },
        "values_pct": {
            "1 bit (unchanged)": share(totals[g.ST_XOR_ZERO]),
            "'10' same window": share(xor_reuse),
            "'11' new window": share(xor_new),
        },
        "avg_bits_same_window": totals[g.ST_XOR_REUSE_BITS] / xor_reuse if xor_reuse else None,
        "avg_bits_new_window": totals[g.ST_XOR_NEW_BITS] / xor_new if xor_new else None,
    }
