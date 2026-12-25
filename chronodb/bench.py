"""Throughput benchmark on a real line-protocol file.

Measures, on the real file system:

* parsing only (how much of ingest is text handling),
* ingest: parse + log append + head + block writes, with an fsync per batch,
* reopening the database (log replay),
* queries, first cold (nothing cached, chunks read from disk and decoded)
  and then warm (decoded chunks cached).

Each timing is reported twice: wall-clock, and the CPU time this process
used. On a busy machine the two drift apart; the README quotes both.
"""

from __future__ import annotations

import os
import platform
import sys
import time
from itertools import islice

from chronodb.db import DB, Options
from chronodb.engine import query_range, query_raw
from chronodb.errors import ChronoError
from chronodb.labels import METRIC, Matcher, format_labels
from chronodb.lineproto import parse_line
from chronodb.ql import Selector, parse
from chronodb.timeutil import format_duration


def _timed(fn):  # type: ignore[no-untyped-def]
    wall = time.perf_counter()
    cpu = time.process_time()
    value = fn()
    return value, time.perf_counter() - wall, time.process_time() - cpu


def _rate(count: int, seconds: float) -> int:
    return round(count / seconds) if seconds > 0 else 0


def machine() -> dict:
    load = None
    if hasattr(os, "getloadavg"):
        try:
            load = [round(x, 2) for x in os.getloadavg()]
        except OSError:
            load = None
    return {
        "platform": platform.platform(),
        "machine": platform.machine(),
        "python": sys.version.split()[0],
        "cpus": os.cpu_count(),
        "load_average_1_5_15_min": load,
    }


def run_bench(
    path: str,
    directory: str,
    precision: str = "ns",
    batch_lines: int = 5000,
    block_range: int | None = None,
    sync: bool = True,
    max_lines: int | None = None,
) -> dict:
    """Run the whole benchmark. ``directory`` must not exist or be empty."""
    if os.path.isdir(path):
        raise ChronoError(f"{path} is a directory, not a line-protocol file")
    try:
        with open(path, encoding="utf-8", newline="") as f:
            lines = f.readlines() if max_lines is None else list(islice(f, max_lines))
    except OSError as exc:
        raise ChronoError(f"cannot read {path}: {exc.strerror or exc}") from None
    except UnicodeDecodeError:
        raise ChronoError(f"{path} is not valid UTF-8") from None
    if not lines:
        raise ChronoError(f"{path} is empty")
    file_bytes = sum(len(x.encode("utf-8")) for x in lines)
    report: dict = {
        "file": os.path.basename(path),
        "lines": len(lines),
        "megabytes": round(file_bytes / 1e6, 2),
        "machine_before": machine(),
        "settings": {"batch_lines": batch_lines, "fsync_per_batch": sync},
    }

    def parse_only() -> int:
        n = 0
        for line in lines:
            n += len(parse_line(line, precision))
        return n

    samples, wall, cpu = _timed(parse_only)
    report["parse_only"] = {
        "samples": samples,
        "seconds": round(wall, 3),
        "cpu_seconds": round(cpu, 3),
        "samples_per_sec": _rate(samples, wall),
        "lines_per_sec": _rate(len(lines), wall),
        "megabytes_per_sec": round(file_bytes / 1e6 / wall, 2),
    }

    options = Options(block_range=block_range, sync=sync)
    db = DB.open(directory, options)

    def ingest() -> tuple[int, int]:
        accepted = batches = 0
        for start in range(0, len(lines), batch_lines):
            batch = []
            for line in lines[start : start + batch_lines]:
                batch.extend(parse_line(line, precision))
            accepted += db.append(batch).accepted
            batches += 1
        return accepted, batches

    (accepted, batches), wall, cpu = _timed(ingest)
    report["ingest"] = {
        "samples_accepted": accepted,
        "samples_refused": samples - accepted,
        "batches": batches,
        "seconds": round(wall, 3),
        "cpu_seconds": round(cpu, 3),
        "samples_per_sec": _rate(accepted, wall),
        "samples_per_cpu_sec": _rate(accepted, cpu),
        "lines_per_sec": _rate(len(lines), wall),
        "megabytes_per_sec": round(file_bytes / 1e6 / wall, 2),
    }
    stats = db.stats()
    report["storage"] = {
        "series": stats["series"],
        "blocks": len(stats["blocks"]),
        "samples_in_blocks": stats["block_samples"],
        "samples_in_head": stats["head"]["samples"],
        "block_bytes": stats["block_bytes"],
        "block_bytes_per_sample": stats["block_bytes_per_sample"],
        "wal_bytes_now": stats["wal"]["bytes"],
        "wal_bytes_written": stats["counters"]["wal_bytes"],
        "compactions": stats["counters"]["compactions"],
    }
    db.close()

    db, wall, cpu = _timed(lambda: DB.open(directory, Options()))
    report["reopen"] = {
        "seconds": round(wall, 3),
        "cpu_seconds": round(cpu, 3),
        "samples_replayed_from_log": db.recovery.samples_replayed,
    }

    try:
        report["queries"] = _queries(directory, db)
    finally:
        db.close()
    report["machine_after"] = machine()
    return report


def _queries(directory: str, db: DB) -> list[dict]:
    span = db.time_range()
    if span is None:
        return []
    low, high = span
    # Benchmark the series with the most samples, and its whole metric.
    best = max(db.select([]), key=lambda row: len(row[1]))
    labels = best[0]
    one = str(Selector(tuple(Matcher(k, "=", v) for k, v in labels)))
    metric = dict(labels)[METRIC]
    whole = str(Selector((Matcher(METRIC, "=", metric),)))
    length = max(1, high - low)
    spacing = length / max(1, len(best[1]) - 1)
    # A round window that holds about 20 samples or more, and at most ~1000
    # steps over the whole time range.
    wanted = max(20 * spacing, length / 1000)
    nice = [1000, 10_000, 60_000, 300_000, 900_000, 3_600_000, 21_600_000, 86_400_000]
    step = next((n for n in nice if n >= wanted), 7 * 86_400_000)
    w = format_duration(step)
    cases = [
        ("raw scan, one series, whole time range", one, None),
        (f"avg_over_time, one series, {w} windows", f"avg_over_time({one}[{w}])", step),
        (
            f"quantile_over_time(0.99), one series, {w} windows",
            f"quantile_over_time(0.99, {one}[{w}])",
            step,
        ),
        (f"rate, one series, {w} windows", f"rate({one}[{w}])", step),
        (
            f"max by () of max_over_time, every series of the metric, {w} windows",
            f"max(max_over_time({whole}[{w}]))",
            step,
        ),
    ]
    out = []
    for title, text, query_step in cases:
        row: dict = {"what": title, "query": text, "series": format_labels(labels)}
        for mode in ("cold", "warm"):
            if mode == "cold":
                # A fresh handle: nothing decoded, nothing cached by us. (The
                # operating system may still have the file in its page cache.)
                db.close()
                db = DB.open(directory, Options())
            before = db.counters["chunks_decoded"] + db.counters["chunk_cache_hits"]
            decoded_before = db.counters["chunks_decoded"]

            def go(text=text, query_step=query_step, db=db):  # type: ignore[no-untyped-def]
                if query_step is None:
                    return query_raw(db, text, low, high)
                return query_range(db, text, low, high, query_step)

            result, wall, cpu = _timed(go)
            chunks = db.counters["chunks_decoded"] + db.counters["chunk_cache_hits"] - before
            decoded = db.counters["chunks_decoded"] - decoded_before
            # Samples the query had to look at: every sample of every
            # matching series in the range.
            touched = sum(len(ts) for _, ts, _ in db.select(_matchers(text, one, whole), low, high))
            row[mode] = {
                "seconds": round(wall, 4),
                "cpu_seconds": round(cpu, 4),
                "samples_scanned": touched,
                "samples_per_sec": _rate(touched, wall),
                "chunks_touched": chunks,
                "chunks_decoded": decoded,
                "points_returned": sum(len(s.points) for s in result),
            }
        out.append(row)
    return out


def _matchers(text: str, one: str, whole: str) -> list[Matcher]:
    tree = parse(whole if whole in text and one not in text else one)
    return list(tree.matchers)  # type: ignore[union-attr]
