"""The write-ahead log.

Every write is appended here and fsynced before it is acknowledged, so a
crash cannot lose it. The log is a directory of numbered segment files:

    wal/00000001.log, wal/00000002.log, ...

A segment starts with a 20-byte header (magic, version, flags, CRC) and then
holds records. A record is one commit: the series it introduces and the
samples it adds.

    u32 length | u32 CRC-32 of payload | payload

    payload:  u8  record type (1)
              u32 number of new series
                  each: u32 ref, u16 label count, then per label
                        u16 length + name bytes, u16 length + value bytes
              u32 number of samples
                  each: u32 series ref, i64 timestamp, f64 value   (20 bytes)

One commit is one record under one checksum, so after a crash a commit is
either wholly there or wholly absent.

A segment with the CHECKPOINT flag is a snapshot of everything still in
memory at the time it was written. Recovery starts from the newest
checkpoint and ignores (then deletes) every segment before it.
"""

from __future__ import annotations

import struct
import zlib
from dataclasses import dataclass, field

from chronodb.errors import CorruptionError
from chronodb.fs import FileSystem, WritableFile
from chronodb.labels import Labels

MAGIC = b"CHRONWAL"
VERSION = 1
FLAG_CHECKPOINT = 1
HEADER = struct.Struct(">8sII")
HEADER_SIZE = HEADER.size + 4
FRAME = struct.Struct(">II")
RECORD_COMMIT = 1
MAX_RECORD_BYTES = 64 * 1024 * 1024
SAMPLE_SIZE = 20

SeriesDef = tuple[int, Labels]
WalSample = tuple[int, int, float]


def segment_name(number: int) -> str:
    return f"{number:08d}.log"


def parse_segment_name(name: str) -> int | None:
    if len(name) == 12 and name.endswith(".log") and name[:8].isdigit():
        return int(name[:8])
    return None


def encode_header(flags: int) -> bytes:
    body = HEADER.pack(MAGIC, VERSION, flags)
    return body + struct.pack(">I", zlib.crc32(body))


def encode_record(series: list[SeriesDef], samples: list[WalSample]) -> bytes:
    """Build one framed commit record."""
    parts = [struct.pack(">BI", RECORD_COMMIT, len(series))]
    for ref, labels in series:
        parts.append(struct.pack(">IH", ref, len(labels)))
        for name, value in labels:
            n = name.encode("utf-8")
            v = value.encode("utf-8")
            parts.append(struct.pack(">H", len(n)))
            parts.append(n)
            parts.append(struct.pack(">H", len(v)))
            parts.append(v)
    count = len(samples)
    parts.append(struct.pack(">I", count))
    if count:
        flat: list[int | float] = []
        for sample in samples:
            flat.extend(sample)
        parts.append(struct.pack(">" + "Iqd" * count, *flat))
    payload = b"".join(parts)
    return FRAME.pack(len(payload), zlib.crc32(payload)) + payload


def decode_payload(payload: bytes) -> tuple[list[SeriesDef], list[WalSample]]:
    """Inverse of the payload half of ``encode_record``. Raises ``ValueError``."""
    try:
        kind, n_series = struct.unpack_from(">BI", payload, 0)
        if kind != RECORD_COMMIT:
            raise ValueError(f"unknown record type {kind}")
        pos = 5
        series: list[SeriesDef] = []
        for _ in range(n_series):
            ref, n_labels = struct.unpack_from(">IH", payload, pos)
            pos += 6
            pairs = []
            for _ in range(n_labels):
                texts = []
                for _ in range(2):
                    (size,) = struct.unpack_from(">H", payload, pos)
                    pos += 2
                    raw = payload[pos : pos + size]
                    if len(raw) != size:
                        raise ValueError("label runs past the end of the record")
                    texts.append(raw.decode("utf-8"))
                    pos += size
                pairs.append((texts[0], texts[1]))
            series.append((ref, tuple(pairs)))
        (count,) = struct.unpack_from(">I", payload, pos)
        pos += 4
        if len(payload) - pos != count * SAMPLE_SIZE:
            raise ValueError("sample count does not match the record length")
        flat = struct.unpack_from(">" + "Iqd" * count, payload, pos)
        samples = [(flat[i], flat[i + 1], flat[i + 2]) for i in range(0, 3 * count, 3)]
        return series, samples
    except (struct.error, UnicodeDecodeError) as exc:
        raise ValueError(str(exc)) from None


@dataclass
class SegmentScan:
    """What reading one segment file found."""

    name: str
    flags: int = 0
    records: list[tuple[list[SeriesDef], list[WalSample]]] = field(default_factory=list)
    valid_bytes: int = 0  # the file is good up to here
    size: int = 0
    error: str | None = None  # why reading stopped early, if it did

    @property
    def is_checkpoint(self) -> bool:
        return bool(self.flags & FLAG_CHECKPOINT)


def scan_segment(data: bytes, name: str) -> SegmentScan:
    """Read every good record from the start of a segment.

    Never raises for bad data: it stops at the first thing that is wrong and
    says what and where. The caller decides whether that is a torn final
    write (fine) or damage (not fine).
    """
    scan = SegmentScan(name=name, size=len(data))
    if len(data) < HEADER_SIZE:
        scan.error = f"header is cut short ({len(data)} of {HEADER_SIZE} bytes)"
        return scan
    magic, version, flags = HEADER.unpack_from(data, 0)
    (crc,) = struct.unpack_from(">I", data, HEADER.size)
    if magic != MAGIC or zlib.crc32(data[: HEADER.size]) != crc:
        scan.error = "header is damaged"
        return scan
    if version != VERSION:
        scan.error = f"unsupported log version {version}"
        return scan
    scan.flags = flags
    pos = HEADER_SIZE
    scan.valid_bytes = pos
    end = len(data)
    while pos < end:
        if end - pos < FRAME.size:
            scan.error = f"record header at byte {pos} is cut short"
            break
        length, crc = FRAME.unpack_from(data, pos)
        start = pos + FRAME.size
        if length > MAX_RECORD_BYTES or start + length > end:
            scan.error = f"record at byte {pos} claims {length} bytes, more than the file holds"
            break
        payload = data[start : start + length]
        if zlib.crc32(payload) != crc:
            scan.error = f"record at byte {pos} fails its checksum"
            break
        try:
            scan.records.append(decode_payload(payload))
        except ValueError as exc:
            scan.error = f"record at byte {pos} has a good checksum but bad contents: {exc}"
            break
        pos = start + length
        scan.valid_bytes = pos
    return scan


class WalWriter:
    """Appends records to the newest segment and starts new ones when full."""

    def __init__(self, fs: FileSystem, directory: str, number: int, segment_bytes: int) -> None:
        self._fs = fs
        self._dir = directory
        self._segment_bytes = segment_bytes
        self.number = number
        self._file: WritableFile | None = None
        self._size = 0
        self.bytes_written = 0
        self._start(number)

    def _start(self, number: int) -> None:
        f = self._fs.create(f"{self._dir}/{segment_name(number)}")
        header = encode_header(0)
        f.write(header)
        f.sync()
        self._fs.sync_dir(self._dir)
        self._file = f
        self.number = number
        self._size = len(header)

    def append(self, record: bytes) -> None:
        if self._file is None:
            raise CorruptionError("the write-ahead log is closed")
        if self._size > HEADER_SIZE and self._size + len(record) > self._segment_bytes:
            # The old segment must be durable before a newer one exists:
            # recovery only forgives a torn tail in the newest segment.
            self._file.sync()
            self._file.close()
            self._file = None
            self._start(self.number + 1)
        self._file.write(record)  # type: ignore[union-attr]
        self._size += len(record)
        self.bytes_written += len(record)

    def sync(self) -> None:
        if self._file is not None:
            self._file.sync()

    def close(self) -> None:
        if self._file is not None:
            self._file.close()
            self._file = None


def write_checkpoint(
    fs: FileSystem,
    directory: str,
    number: int,
    series: list[SeriesDef],
    samples: list[WalSample],
    batch: int = 4096,
) -> None:
    """Write a checkpoint segment atomically (temp file, fsync, rename).

    It holds every series and sample given, in the same record format as a
    normal segment. The caller fsyncs the directory.
    """
    tmp = f"{directory}/{segment_name(number)}.tmp"
    f = fs.create(tmp)
    try:
        f.write(encode_header(FLAG_CHECKPOINT))
        f.write(encode_record(series, []))
        for i in range(0, len(samples), batch):
            f.write(encode_record([], samples[i : i + batch]))
        f.sync()
    finally:
        f.close()
    fs.replace(tmp, f"{directory}/{segment_name(number)}")
