"""Offline integrity check: read every byte the database owns and test it.

``verify`` does not go through the engine's open path, so it still works on
a database too damaged to open, and it never changes anything.
"""

from __future__ import annotations

from dataclasses import dataclass, field

from chronodb import wal
from chronodb.block import Block, parse_block_name
from chronodb.db import BLOCKS_DIR, CONFIG_FILE, WAL_DIR
from chronodb.errors import CorruptionError
from chronodb.fs import FileSystem
from chronodb.gorilla import decode_chunk


@dataclass
class VerifyReport:
    problems: list[str] = field(default_factory=list)  # damage
    notes: list[str] = field(default_factory=list)  # expected leftovers of a crash
    blocks: int = 0
    series: int = 0
    chunks: int = 0
    samples: int = 0
    wal_segments: int = 0
    wal_records: int = 0
    wal_samples: int = 0

    @property
    def ok(self) -> bool:
        return not self.problems


def _verify_block(fs: FileSystem, name: str, report: VerifyReport) -> tuple[int, int] | None:
    path = f"{BLOCKS_DIR}/{name}"
    try:
        block = Block(fs, BLOCKS_DIR, name)
    except CorruptionError as exc:
        report.problems.append(str(exc))
        return None
    try:
        meta = block.meta
        samples = chunks = 0
        low: int | None = None
        high: int | None = None
        expected_postings: dict[tuple[str, str], list[int]] = {}
        previous_labels = None
        for number, (labels, refs) in enumerate(block.series_list):
            if previous_labels is not None and labels <= previous_labels:
                report.problems.append(f"{path}: series are not in sorted order")
            previous_labels = labels
            for pair in labels:
                expected_postings.setdefault(pair, []).append(number)
            last_t: int | None = None
            for ref in refs:
                chunks += 1
                try:
                    ts, _ = decode_chunk(block.read_chunk(ref))
                except CorruptionError as exc:
                    report.problems.append(
                        str(exc)
                        if path in str(exc)
                        else f"{path}: chunk at byte {ref.offset}: {exc}"
                    )
                    continue
                samples += len(ts)
                in_order = all(a < b for a, b in zip(ts, ts[1:], strict=False))
                if (
                    len(ts) != ref.count
                    or ts[0] != ref.mint
                    or ts[-1] != ref.maxt
                    or not in_order
                    or (last_t is not None and ts[0] <= last_t)
                ):
                    report.problems.append(
                        f"{path}: chunk at byte {ref.offset} does not match its index entry"
                    )
                last_t = ts[-1]
                low = ts[0] if low is None else min(low, ts[0])
                high = ts[-1] if high is None else max(high, ts[-1])
        if expected_postings != block.postings:
            report.problems.append(f"{path}: the label index does not match the series list")
        found = (len(block.series_list), chunks, samples, low, high)
        claimed = (meta.series, meta.chunks, meta.samples, meta.mint, meta.maxt)
        if found != claimed and not any(path in p for p in report.problems):
            report.problems.append(
                f"{path}: meta.json says series/chunks/samples/min/max = {claimed}, found {found}"
            )
        report.blocks += 1
        report.series += len(block.series_list)
        report.chunks += chunks
        report.samples += samples
        return meta.mint, meta.maxt
    finally:
        block.close()


def verify(fs: FileSystem) -> VerifyReport:
    """Check every block and log segment. Never raises for damaged data."""
    report = VerifyReport()
    if not fs.exists(CONFIG_FILE):
        report.problems.append(f"{CONFIG_FILE} is missing: this is not a chronodb database")
        return report
    ranges: list[tuple[int, int, str]] = []
    replaced: set[int] = set()
    if fs.exists(BLOCKS_DIR):
        for name in fs.listdir(BLOCKS_DIR):
            if name.endswith((".tmp", ".del")):
                report.notes.append(
                    f"{BLOCKS_DIR}/{name}: left over from a crash; removed on next open"
                )
                continue
            block_id = parse_block_name(name)
            if block_id is None:
                report.notes.append(f"{BLOCKS_DIR}/{name}: not a chronodb file; ignored")
                continue
            span = _verify_block(fs, name, report)
            if span is not None:
                ranges.append((*span, name))
                try:
                    replaced.update(Block(fs, BLOCKS_DIR, name).meta.sources)
                except CorruptionError:
                    pass
    live = sorted(r for r in ranges if parse_block_name(r[2]) not in replaced)
    for r in ranges:
        if parse_block_name(r[2]) in replaced:
            report.notes.append(
                f"{BLOCKS_DIR}/{r[2]}: already merged into a newer block; removed on next open"
            )
    for a, b in zip(live, live[1:], strict=False):
        if b[0] <= a[1]:
            report.problems.append(f"blocks {a[2]} and {b[2]} overlap in time")

    numbers = []
    if fs.exists(WAL_DIR):
        for name in fs.listdir(WAL_DIR):
            number = wal.parse_segment_name(name)
            if number is not None:
                numbers.append(number)
            elif name.endswith(".tmp"):
                report.notes.append(
                    f"{WAL_DIR}/{name}: left over from a crash; removed on next open"
                )
    numbers.sort()
    scans = [
        wal.scan_segment(fs.read(f"{WAL_DIR}/{wal.segment_name(n)}"), wal.segment_name(n))
        for n in numbers
    ]
    start = 0
    for i, scan in enumerate(scans):
        if scan.is_checkpoint:
            start = i
    for i, scan in enumerate(scans):
        path = f"{WAL_DIR}/{scan.name}"
        if i < start:
            report.notes.append(f"{path}: older than the newest checkpoint; removed on next open")
            continue
        report.wal_segments += 1
        report.wal_records += len(scan.records)
        report.wal_samples += sum(len(samples) for _, samples in scan.records)
        if scan.error is None:
            continue
        if i == len(scans) - 1 and not scan.is_checkpoint:
            report.notes.append(
                f"{path}: {scan.error}. This is what a crash during a write leaves; "
                f"the last {scan.size - scan.valid_bytes} bytes are dropped on next open"
            )
        else:
            report.problems.append(f"{path}: {scan.error}")
    return report
