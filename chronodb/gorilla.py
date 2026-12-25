"""Gorilla compression for one chunk of (timestamp, value) samples.

This follows section 4.1 of "Gorilla: A Fast, Scalable, In-Memory Time Series
Database" (Pelkonen et al., VLDB 2015).

Timestamps: store the delta of deltas. For samples that arrive on a fixed
interval the delta of deltas is zero, and a zero costs one bit.

    D == 0              ->  '0'
    D in [-63, 64]      ->  '10'   + 7 bits
    D in [-255, 256]    ->  '110'  + 9 bits
    D in [-2047, 2048]  ->  '1110' + 12 bits
    anything else       ->  '1111' + 32 bits

Values: XOR each 64-bit float with the previous one. Similar floats share
their sign, exponent and top mantissa bits, so the XOR is mostly zeros.

    XOR == 0                                     ->  '0'
    meaningful bits fit in the previous window   ->  '10' + those bits
    otherwise                                    ->  '11' + 5 bits leading zeros
                                                          + 6 bits length + the bits

Chunk layout (big-endian bit stream):

    16 bits   number of samples (1..65535)
    64 bits   first timestamp, two's complement
    64 bits   first value, raw IEEE-754 bits
    then for every later sample: timestamp code, value code
    zero padding to a whole byte

Where this differs from the paper, and why:

* The paper stores a block start time aligned to two hours and the first
  timestamp as a 14-bit delta from it. Here the first timestamp is stored
  whole (64 bits) and the second timestamp's delta goes through the same
  buckets as every delta of deltas (as if the delta before it were zero).
  That lets a chunk start anywhere and hold any integer time unit.
* A delta of deltas that does not fit in 32 signed bits cannot be stored.
  ``fits`` reports that and the caller starts a new chunk instead.
* The length field is 6 bits but a length can be 1..64. 64 is stored as 0,
  the same fix Prometheus uses. The leading-zero count is 5 bits, so it is
  capped at 31; extra leading zeros are stored as meaningful bits.
"""

from __future__ import annotations

import struct

from chronodb import faults
from chronodb.errors import CorruptionError

MAX_SAMPLES = 0xFFFF
INT64_MIN = -(1 << 63)
INT64_MAX = (1 << 63) - 1
DOD_MIN = -(1 << 31)
DOD_MAX = (1 << 31) - 1

_MASK64 = (1 << 64) - 1
_PACK_D = struct.Struct(">d").pack
_UNPACK_Q = struct.Struct(">Q").unpack
_PACK_Q = struct.Struct(">Q").pack
_UNPACK_D = struct.Struct(">d").unpack

# Indexes into the optional statistics list filled in by ``encode_chunk``.
(
    ST_SAMPLES,
    ST_TS_BITS,
    ST_VAL_BITS,
    ST_HEADER_BITS,
    ST_DOD_ZERO,
    ST_DOD_7,
    ST_DOD_9,
    ST_DOD_12,
    ST_DOD_32,
    ST_XOR_ZERO,
    ST_XOR_REUSE,
    ST_XOR_NEW,
    ST_XOR_REUSE_BITS,
    ST_XOR_NEW_BITS,
    ST_CHUNKS,
    ST_BYTES,
) = range(16)
STATS_LEN = 16


def float_to_bits(value: float) -> int:
    return _UNPACK_Q(_PACK_D(value))[0]


def bits_to_float(bits: int) -> float:
    return _UNPACK_D(_PACK_Q(bits))[0]


def fits(prev_delta: int, delta: int) -> bool:
    """Can a timestamp with this delta follow one with ``prev_delta``?"""
    return DOD_MIN <= delta - prev_delta <= DOD_MAX


def encode_chunk(ts: list[int], vs: list[float], stats: list[int] | None = None) -> bytes:
    """Compress parallel lists of timestamps and float values into one chunk.

    Raises ``ValueError`` for input a chunk cannot hold: no samples, too many
    samples, a timestamp outside int64, or a delta of deltas outside 32 bits.
    Timestamps do not have to increase; the storage engine enforces that.
    """
    n = len(ts)
    if n != len(vs):
        raise ValueError("timestamps and values differ in length")
    if n == 0:
        raise ValueError("a chunk needs at least one sample")
    if n > MAX_SAMPLES:
        raise ValueError(f"a chunk holds at most {MAX_SAMPLES} samples, got {n}")
    bug_dod = faults.on("dod-boundary")
    bug_xor = faults.on("xor-window")
    dod7_low = -64 if bug_dod else -63

    t_prev = ts[0]
    if not INT64_MIN <= t_prev <= INT64_MAX:
        raise ValueError(f"timestamp {t_prev} does not fit in 64 bits")
    pack_d = _PACK_D
    unpack_q = _UNPACK_Q
    v_prev = unpack_q(pack_d(vs[0]))[0]
    out = bytearray()
    acc = (((n << 64) | (t_prev & _MASK64)) << 64) | v_prev
    nbits = 144
    delta_prev = 0
    w_lead = -1
    w_trail = 0
    w_sig = 0
    ts_bits = 0
    c_zero = c7 = c9 = c12 = c32 = 0
    x_zero = x_reuse = x_new = x_reuse_bits = x_new_bits = 0

    for i in range(1, n):
        t = ts[i]
        delta = t - t_prev
        dod = delta - delta_prev
        t_prev = t
        delta_prev = delta
        if dod == 0:
            acc <<= 1
            nbits += 1
            c_zero += 1
        elif dod7_low <= dod <= 64:
            acc = (acc << 9) | 0x100 | ((dod + 63) & 0x7F)
            nbits += 9
            c7 += 1
        elif -255 <= dod <= 256:
            acc = (acc << 12) | 0xC00 | (dod + 255)
            nbits += 12
            c9 += 1
        elif -2047 <= dod <= 2048:
            acc = (acc << 16) | 0xE000 | (dod + 2047)
            nbits += 16
            c12 += 1
        elif DOD_MIN <= dod <= DOD_MAX:
            acc = (acc << 36) | 0xF00000000 | (dod & 0xFFFFFFFF)
            nbits += 36
            c32 += 1
        else:
            raise ValueError(
                f"timestamp step at sample {i} changes by {dod}, which does not fit in 32 bits"
            )

        v = unpack_q(pack_d(vs[i]))[0]
        x = v ^ v_prev
        v_prev = v
        if x == 0:
            acc <<= 1
            nbits += 1
            x_zero += 1
        else:
            lead = 64 - x.bit_length()
            if lead > 31:
                lead = 31
            trail = (x & -x).bit_length() - 1
            if lead >= w_lead >= 0 and (trail >= w_trail or bug_xor):
                acc = (((acc << 2) | 0b10) << w_sig) | ((x >> w_trail) & ((1 << w_sig) - 1))
                nbits += 2 + w_sig
                x_reuse += 1
                x_reuse_bits += 2 + w_sig
            else:
                w_lead = lead
                w_trail = trail
                w_sig = 64 - lead - trail
                acc = (((((acc << 2) | 0b11) << 5 | lead) << 6 | (w_sig & 63)) << w_sig) | (
                    x >> trail
                )
                nbits += 13 + w_sig
                x_new += 1
                x_new_bits += 13 + w_sig

        if nbits >= 512:
            # Move whole bytes out of the accumulator so it stays small.
            rem = nbits & 7
            out += (acc >> rem).to_bytes(nbits >> 3, "big")
            acc &= (1 << rem) - 1
            nbits = rem

    if nbits:
        pad = -nbits & 7
        out += (acc << pad).to_bytes((nbits + pad) >> 3, "big")

    if stats is not None:
        ts_bits = c_zero + 9 * c7 + 12 * c9 + 16 * c12 + 36 * c32
        stats[ST_SAMPLES] += n
        stats[ST_TS_BITS] += ts_bits
        stats[ST_VAL_BITS] += x_zero + x_reuse_bits + x_new_bits
        stats[ST_HEADER_BITS] += 144
        stats[ST_DOD_ZERO] += c_zero
        stats[ST_DOD_7] += c7
        stats[ST_DOD_9] += c9
        stats[ST_DOD_12] += c12
        stats[ST_DOD_32] += c32
        stats[ST_XOR_ZERO] += x_zero
        stats[ST_XOR_REUSE] += x_reuse
        stats[ST_XOR_NEW] += x_new
        stats[ST_XOR_REUSE_BITS] += x_reuse_bits
        stats[ST_XOR_NEW_BITS] += x_new_bits
        stats[ST_CHUNKS] += 1
        stats[ST_BYTES] += len(out)
    return bytes(out)


def chunk_count(data: bytes) -> int:
    """Number of samples in a chunk, read from its header."""
    if len(data) < 18:
        raise CorruptionError(f"chunk is {len(data)} bytes, shorter than its 18-byte header")
    return (data[0] << 8) | data[1]


def decode_chunk(data: bytes) -> tuple[list[int], list[float]]:
    """Inverse of ``encode_chunk``. Returns (timestamps, values).

    Raises ``CorruptionError`` if the bytes cannot be a chunk: too short, a
    count of zero, a bit stream that ends early, or left-over bytes.
    """
    total = len(data)
    if total < 18:
        raise CorruptionError(f"chunk is {total} bytes, shorter than its 18-byte header")
    n = (data[0] << 8) | data[1]
    if n == 0:
        raise CorruptionError("chunk header says it holds zero samples")
    t = int.from_bytes(data[2:10], "big", signed=True)
    v = int.from_bytes(data[10:18], "big")
    ts = [t]
    vbits = [v]
    if n > 1:
        ts_append = ts.append
        vb_append = vbits.append
        from_bytes = int.from_bytes
        pos = 18  # next byte to load
        acc = 0  # loaded but unread bits, right-aligned
        avail = 0  # how many of them
        delta = 0
        w_trail = 0
        w_sig = -1
        # A sample needs at most 36 + 77 = 113 bits. Refill so that many are
        # always loaded; past the end of the data, load zeros and check after.
        for _ in range(n - 1):
            if avail < 120:
                piece = data[pos : pos + 64]
                got = len(piece)
                if got < 16:
                    piece = piece + b"\x00" * (16 - got)
                    got = 16
                acc = ((acc & ((1 << avail) - 1)) << (got * 8)) | from_bytes(piece, "big")
                avail += got * 8
                pos += got

            # --- timestamp ---
            avail -= 4
            head = (acc >> avail) & 0xF
            if head < 8:  # '0'
                avail += 3
            elif head < 12:  # '10'
                avail -= 5
                delta += ((acc >> avail) & 0x7F) - 63
            elif head < 14:  # '110'
                avail -= 8
                delta += ((acc >> avail) & 0x1FF) - 255
            elif head == 14:  # '1110'
                avail -= 12
                delta += ((acc >> avail) & 0xFFF) - 2047
            else:  # '1111'
                avail -= 32
                raw = (acc >> avail) & 0xFFFFFFFF
                delta += raw - 0x100000000 if raw & 0x80000000 else raw
            t += delta
            ts_append(t)

            # --- value ---
            avail -= 2
            head = (acc >> avail) & 0b11
            if head < 2:  # '0'
                avail += 1
            elif head == 2:  # '10': same window as before
                if w_sig < 0:
                    raise CorruptionError("chunk reuses a bit window before defining one")
                avail -= w_sig
                v ^= ((acc >> avail) & ((1 << w_sig) - 1)) << w_trail
            else:  # '11': new window
                avail -= 11
                field = (acc >> avail) & 0x7FF
                lead = field >> 6
                w_sig = (field & 63) or 64
                w_trail = 64 - lead - w_sig
                if w_trail < 0:
                    raise CorruptionError("chunk has a bit window wider than 64 bits")
                avail -= w_sig
                v ^= ((acc >> avail) & ((1 << w_sig) - 1)) << w_trail
            vb_append(v)

        # ``pos`` may have run past the end (zero fill). Bits actually used:
        used_bits = pos * 8 - avail
        if used_bits > total * 8:
            raise CorruptionError("chunk bit stream ends before its last sample")
        if (used_bits + 7) >> 3 != total:
            raise CorruptionError(
                f"chunk has {total - ((used_bits + 7) >> 3)} unexpected bytes after its last sample"
            )
    elif total != 18:
        raise CorruptionError(f"chunk has {total - 18} unexpected bytes after its last sample")
    if not INT64_MIN <= min(ts) or not max(ts) <= INT64_MAX:
        raise CorruptionError("chunk decodes to a timestamp outside 64 bits")
    vs = list(struct.unpack(f">{n}d", struct.pack(f">{n}Q", *vbits)))
    return ts, vs
