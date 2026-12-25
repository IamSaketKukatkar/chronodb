"""Command line."""

from __future__ import annotations

import argparse
import json
import os
import sys
import time
from collections.abc import Iterator

from chronodb import __version__, faults
from chronodb.db import DB, Options
from chronodb.engine import DEFAULT_LOOKBACK, Series, query_range, query_raw
from chronodb.errors import ChronoError, LineProtocolError, QueryError, UsageError
from chronodb.fs import OsFileSystem
from chronodb.labels import format_labels, make_labels
from chronodb.lineproto import PRECISIONS, parse_line
from chronodb.ql import Selector, parse
from chronodb.timeutil import format_duration, format_time, parse_duration, parse_time

EXIT_OK = 0
EXIT_FINDINGS = 1
EXIT_USAGE = 2
EXIT_CANNOT_RUN = 3
EXIT_INTERRUPTED = 130

MAX_STDIN_LINE = 1024 * 1024


# -- argument types -----------------------------------------------------------


def _positive(text: str) -> int:
    try:
        value = int(text)
    except ValueError:
        raise argparse.ArgumentTypeError(f"{text!r} is not a whole number") from None
    if value < 1:
        raise argparse.ArgumentTypeError(f"must be at least 1, got {value}")
    return value


def _non_negative(text: str) -> int:
    try:
        value = int(text)
    except ValueError:
        raise argparse.ArgumentTypeError(f"{text!r} is not a whole number") from None
    if value < 0:
        raise argparse.ArgumentTypeError(f"cannot be negative, got {value}")
    return value


def _duration(text: str) -> int:
    try:
        return parse_duration(text)
    except ValueError as exc:
        raise argparse.ArgumentTypeError(str(exc)) from None


def _when(text: str) -> int:
    try:
        return parse_time(text)
    except ValueError as exc:
        raise argparse.ArgumentTypeError(str(exc)) from None


def _port(text: str) -> int:
    value = _non_negative(text)
    if value > 65535:
        raise argparse.ArgumentTypeError(f"a port is at most 65535, got {value}")
    return value


def _chunk_size(text: str) -> int:
    value = _positive(text)
    if value > 0xFFFF:
        raise argparse.ArgumentTypeError(f"a chunk holds at most 65535 samples, got {value}")
    return value


def _workers(text: str) -> int:
    value = _positive(text)
    if value > 64:
        raise argparse.ArgumentTypeError(f"at most 64 workers, got {value}")
    return value


# -- helpers -------------------------------------------------------------------


def _num(v: float) -> str:
    if v == v and abs(v) < 1e15 and v == int(v):
        return str(int(v))
    return repr(v)


def _emit_json(doc: object) -> None:
    sys.stdout.write(json.dumps(doc, indent=2, ensure_ascii=False, allow_nan=False) + "\n")


def _open(path: str, *, read_only: bool, **overrides: object) -> DB:
    return DB.open(path, Options(read_only=read_only, **overrides), create=False)  # type: ignore[arg-type]


def _lines(path: str) -> Iterator[bytes]:
    """Yield raw lines from a file, or from standard input for ``-``."""
    if path == "-":
        yield from sys.stdin.buffer
        return
    if os.path.isdir(path):
        raise ChronoError(f"{path} is a directory, not a file")
    try:
        with open(path, "rb") as f:
            yield from f
    except OSError as exc:
        raise ChronoError(f"cannot read {path}: {exc.strerror or exc}") from None


def _series_json(result: list[Series]) -> list[dict]:
    from chronodb.server import series_to_json

    return series_to_json(result)


# -- commands --------------------------------------------------------------------


def cmd_ingest(args: argparse.Namespace) -> int:
    db = DB.open(
        args.db,
        Options(
            block_range=args.block_range,
            max_chunk_samples=args.chunk_samples,
            retention=args.retention or 0,
            sync=not args.no_sync,
        ),
    )
    started = time.perf_counter()
    lines = bad_lines = 0
    errors: list[str] = []
    total = {"accepted": 0, "duplicate": 0, "out_of_order": 0, "too_old": 0}
    batch: list = []
    in_batch = 0

    def commit() -> None:
        nonlocal batch, in_batch
        if batch:
            outcome = db.append(batch)
            total["accepted"] += outcome.accepted
            total["duplicate"] += outcome.duplicate
            total["out_of_order"] += outcome.out_of_order
            total["too_old"] += outcome.too_old
        batch = []
        in_batch = 0

    try:
        now = time.time_ns() // 1_000_000
        for number, raw in enumerate(_lines(args.file), 1):
            lines += 1
            try:
                if len(raw) > MAX_STDIN_LINE:
                    raise LineProtocolError(f"line is {len(raw)} bytes long")
                try:
                    text = raw.decode("utf-8")
                except UnicodeDecodeError:
                    raise LineProtocolError("not valid UTF-8") from None
                batch.extend(parse_line(text, args.precision, now))
            except LineProtocolError as exc:
                bad_lines += 1
                if len(errors) < args.max_errors:
                    errors.append(f"line {number}: {exc}")
                continue
            in_batch += 1
            if in_batch >= args.batch:
                commit()
                now = time.time_ns() // 1_000_000
        commit()
    finally:
        db.close()
    seconds = time.perf_counter() - started
    refused = total["out_of_order"] + total["too_old"]
    summary = {
        "lines": lines,
        "bad_lines": bad_lines,
        **total,
        "seconds": round(seconds, 3),
        "samples_per_sec": round(total["accepted"] / seconds) if seconds > 0 else 0,
        "errors": errors,
    }
    for message in errors:
        print(f"chronodb: {message}", file=sys.stderr)
    if bad_lines > len(errors):
        print(f"chronodb: ... and {bad_lines - len(errors)} more bad lines", file=sys.stderr)
    if args.json:
        _emit_json(summary)
    else:
        print(
            f"{lines:,} lines: {total['accepted']:,} samples written in {seconds:.2f} s "
            f"({summary['samples_per_sec']:,} samples/s)"
        )
        if total["duplicate"]:
            print(f"  {total['duplicate']:,} exact duplicates skipped")
        if total["out_of_order"]:
            print(f"  {total['out_of_order']:,} refused: not newer than the series' last sample")
        if total["too_old"]:
            print(f"  {total['too_old']:,} refused: older than data already in a block")
        if bad_lines:
            print(f"  {bad_lines:,} lines could not be parsed")
    return EXIT_FINDINGS if bad_lines or refused else EXIT_OK


def cmd_query(args: argparse.Namespace) -> int:
    with _open(args.db, read_only=True) as db:
        span = db.time_range()
        start = args.start if args.start is not None else (span[0] if span else 0)
        end = args.end if args.end is not None else (span[1] if span else 0)
        if args.step is None:
            result = query_raw(db, args.expr, start, end)
        else:
            result = query_range(db, args.expr, start, end, args.step, args.lookback)
    if args.json:
        _emit_json({"query": args.expr, "start": start, "end": end, "result": _series_json(result)})
    elif args.csv:
        out = sys.stdout
        out.write("series,time_ms,time,value\n")
        for s in result:
            name = format_labels(make_labels(s.labels)) if s.labels else "{}"
            quoted = '"' + name.replace('"', '""') + '"'
            for t, v in s.points:
                out.write(f"{quoted},{t},{format_time(t)},{_num(v)}\n")
    else:
        if not result:
            print("no series matched")
        for s in result:
            name = format_labels(make_labels(s.labels)) if s.labels else "{}"
            count = len(s.points)
            print(f"{name}  ({count:,} point{'s' if count != 1 else ''})")
            shown = s.points if args.limit == 0 else s.points[: args.limit]
            for t, v in shown:
                print(f"  {format_time(t)}  {_num(v)}")
            if len(shown) < count:
                print(f"  ... {count - len(shown):,} more (use --limit 0, --csv or --json)")
    return EXIT_OK


def cmd_series(args: argparse.Namespace) -> int:
    matchers = []
    if args.selector:
        tree = parse(args.selector)
        if not isinstance(tree, Selector):
            raise QueryError('series takes a plain selector such as cpu{host="a"}')
        matchers = list(tree.matchers)
    with _open(args.db, read_only=True) as db:
        found = db.series(matchers)
    if args.json:
        _emit_json([dict(labels) for labels in found])
    else:
        for labels in found:
            print(format_labels(labels))
    return EXIT_OK


def cmd_stats(args: argparse.Namespace) -> int:
    with _open(args.db, read_only=True) as db:
        stats = db.stats()
        recovery = db.recovery
    if args.json:
        _emit_json(stats)
        return EXIT_OK
    print(f"database        {stats['path']}")
    print(f"series          {stats['series']:,}")
    print(f"samples         {stats['samples']:,}")
    if stats["min_time"] is not None:
        print(
            f"time range      {format_time(stats['min_time'])} to {format_time(stats['max_time'])}"
        )
    print(
        f"settings        block range {format_duration(stats['block_range_ms'])}, "
        f"up to {stats['max_chunk_samples']} samples per chunk"
    )
    head = stats["head"]
    print(f"in memory       {head['samples']:,} samples in {head['series']:,} series")
    print(f"log             {stats['wal']['bytes']:,} bytes in {stats['wal']['segments']} segments")
    blocks = stats["blocks"]
    print(f"blocks          {len(blocks)} holding {stats['block_samples']:,} samples")
    if stats["block_bytes_per_sample"] is not None:
        print(
            f"on disk         {stats['block_bytes']:,} bytes = "
            f"{stats['block_bytes_per_sample']:.3f} bytes per sample "
            f"(chunks + index + metadata; raw is 16)"
        )
    for b in blocks[: args.blocks]:
        print(
            f"  {b['name']}  level {b['level']}  {format_time(b['min_time'])} .. "
            f"{format_time(b['max_time'])}  {b['samples']:,} samples  {b['bytes']:,} bytes"
        )
    if len(blocks) > args.blocks:
        print(f"  ... {len(blocks) - args.blocks} more blocks (use --blocks N or --json)")
    if recovery.torn_tail:
        print(f"note            {recovery.torn_tail}")
    return EXIT_OK


def cmd_flush(args: argparse.Namespace) -> int:
    with _open(args.db, read_only=False) as db:
        before = len(db.stats()["blocks"])
        db.flush()
        merges = db.compact() if args.compact else 0
        stats = db.stats()
    print(
        f"wrote {stats['counters']['blocks_written']} blocks "
        f"({before} before, {len(stats['blocks'])} now, {merges} merges)"
    )
    return EXIT_OK


def cmd_compact(args: argparse.Namespace) -> int:
    with _open(args.db, read_only=False, retention=args.retention or 0) as db:
        before = db.stats()
        merges = db.compact()
        after = db.stats()
    print(
        f"{merges} merges: {len(before['blocks'])} blocks ({before['block_bytes']:,} bytes) -> "
        f"{len(after['blocks'])} blocks ({after['block_bytes']:,} bytes); "
        f"{after['counters']['blocks_deleted_by_retention']} deleted by retention"
    )
    return EXIT_OK


def cmd_verify(args: argparse.Namespace) -> int:
    from chronodb.verify import verify

    if not os.path.isdir(args.db):
        raise ChronoError(f"no chronodb database at {args.db}")
    fs = OsFileSystem(args.db)
    fs.lock()
    try:
        report = verify(fs)
    except OSError as exc:
        raise ChronoError(f"cannot read {args.db}: {exc.strerror or exc}") from None
    finally:
        fs.unlock()
    if args.json:
        _emit_json(
            {
                "ok": report.ok,
                "problems": report.problems,
                "notes": report.notes,
                "blocks": report.blocks,
                "series": report.series,
                "chunks": report.chunks,
                "samples": report.samples,
                "wal_segments": report.wal_segments,
                "wal_records": report.wal_records,
                "wal_samples": report.wal_samples,
            }
        )
    else:
        for problem in report.problems:
            print(f"DAMAGE  {problem}")
        for note in report.notes:
            print(f"note    {note}")
        print(
            f"checked {report.blocks} blocks ({report.chunks:,} chunks, "
            f"{report.samples:,} samples) and {report.wal_segments} log segments "
            f"({report.wal_records:,} records): "
            + ("no damage found" if report.ok else f"{len(report.problems)} problems")
        )
    return EXIT_OK if report.ok else EXIT_FINDINGS


def cmd_serve(args: argparse.Namespace) -> int:
    from chronodb.server import check_loopback, make_server

    check_loopback(args.host)
    db = DB.open(args.db, Options(retention=args.retention or 0, sync=not args.no_sync))
    try:
        server = make_server(db, args.host, args.port, quiet=not args.verbose)
        host, port = server.server_address[:2]
        shown = f"[{host}]" if ":" in str(host) else host
        print(f"chronodb listening on http://{shown}:{port} (loopback only); Ctrl-C to stop")
        sys.stdout.flush()
        try:
            server.serve_forever()
        finally:
            server.server_close()
    finally:
        db.close()
    return EXIT_OK


def cmd_measure(args: argparse.Namespace) -> int:
    from chronodb.measure import measure_series, new_totals, summarize

    series: dict = {}
    lines = 0
    for number, raw in enumerate(_lines(args.file), 1):
        lines += 1
        try:
            text = raw.decode("utf-8")
        except UnicodeDecodeError:
            raise ChronoError(f"{args.file}: line {number} is not valid UTF-8") from None
        try:
            for labels, t, v in parse_line(text, args.precision):
                entry = series.setdefault(labels, ([], []))
                entry[0].append(t)
                entry[1].append(v)
        except LineProtocolError as exc:
            raise ChronoError(f"{args.file}: line {number}: {exc}") from None
    divisor = {"ms": 1, "s": 1000}[args.unit]
    totals = new_totals()
    for labels, (ts, vs) in series.items():
        if any(b <= a for a, b in zip(ts, ts[1:], strict=False)):
            raise ChronoError(
                f"{args.file}: series {format_labels(labels)} is not in time order; sort the file"
            )
        if divisor != 1:
            if any(t % divisor for t in ts):
                raise ChronoError(
                    f"{args.file}: series {format_labels(labels)} has timestamps that are "
                    "not whole seconds; use --unit ms"
                )
            ts = [t // divisor for t in ts]
        measure_series(ts, vs, args.chunk_samples, totals)
    result = summarize(totals)
    result["series"] = len(series)
    result["chunk_samples"] = args.chunk_samples
    result["timestamp_unit"] = args.unit
    result["round_trip"] = "bit-exact"
    if args.json:
        _emit_json(result)
        return EXIT_OK
    if not result["samples"]:
        print("no samples")
        return EXIT_OK
    print(
        f"{result['samples']:,} samples in {len(series)} series, chunks of up to "
        f"{args.chunk_samples}, timestamps in {args.unit}"
    )
    print(
        f"{result['bytes']:,} bytes = {result['bytes_per_sample']:.3f} bytes per sample "
        f"({result['compression_ratio']:.1f}x smaller than 16 raw bytes)"
    )
    print(
        f"  per sample: timestamps {result['timestamp_bits_per_sample']:.2f} bits, "
        f"values {result['value_bits_per_sample']:.2f} bits, "
        f"chunk headers {result['header_bits_per_sample']:.2f} bits"
    )
    print("  timestamps: " + ", ".join(f"{v}% {k}" for k, v in result["timestamps_pct"].items()))
    print("  values:     " + ", ".join(f"{v}% {k}" for k, v in result["values_pct"].items()))
    same, fresh = result["avg_bits_same_window"], result["avg_bits_new_window"]
    print(
        "  average size of a changed value: "
        + (f"{same:.1f} bits in the same window" if same else "none reused a window")
        + (f", {fresh:.1f} bits with a new window" if fresh else "")
    )
    print("  every chunk decoded back to the exact input bits")
    return EXIT_OK


def cmd_bench(args: argparse.Namespace) -> int:
    import tempfile

    from chronodb.bench import run_bench

    def go(directory: str) -> dict:
        return run_bench(
            args.file,
            directory,
            precision=args.precision,
            batch_lines=args.batch,
            block_range=args.block_range,
            sync=not args.no_sync,
            max_lines=args.max_lines,
        )

    if args.dir:
        if os.path.exists(args.dir) and (not os.path.isdir(args.dir) or os.listdir(args.dir)):
            raise UsageError(f"--dir {args.dir} must be a new or empty directory")
        report = go(args.dir)
    else:
        with tempfile.TemporaryDirectory(
            prefix="chronodb-bench-", ignore_cleanup_errors=True
        ) as tmp:
            report = go(os.path.join(tmp, "db"))
    if args.json:
        _emit_json(report)
        return EXIT_OK
    m = report["machine_before"]
    print(f"{report['file']}: {report['lines']:,} lines, {report['megabytes']} MB")
    print(
        f"machine: {m['platform']}, {m['cpus']} CPUs, Python {m['python']}, "
        f"load average {m['load_average_1_5_15_min']}"
    )
    p, i, s = report["parse_only"], report["ingest"], report["storage"]
    print(
        f"parse only   {p['samples']:>12,} samples  {p['seconds']:>8.2f} s  "
        f"{p['samples_per_sec']:>10,} samples/s  {p['megabytes_per_sec']} MB/s"
    )
    print(
        f"ingest       {i['samples_accepted']:>12,} samples  {i['seconds']:>8.2f} s  "
        f"{i['samples_per_sec']:>10,} samples/s  {i['megabytes_per_sec']} MB/s  "
        f"(cpu {i['cpu_seconds']} s, {i['batches']} batches"
        f"{', fsync each' if report['settings']['fsync_per_batch'] else ', no fsync'})"
    )
    if s["block_bytes_per_sample"] is not None:
        print(
            f"storage      {s['blocks']} blocks, {s['block_bytes']:,} bytes = "
            f"{s['block_bytes_per_sample']:.3f} bytes/sample; "
            f"{s['samples_in_head']:,} samples in memory"
        )
    r = report["reopen"]
    print(
        f"reopen       {r['seconds']:.3f} s ({r['samples_replayed_from_log']:,} samples replayed)"
    )
    for q in report["queries"]:
        print(f"query: {q['what']}")
        for mode in ("cold", "warm"):
            x = q[mode]
            print(
                f"  {mode}  {x['seconds'] * 1000:>9.1f} ms  "
                f"{x['samples_scanned']:>10,} samples scanned  "
                f"{x['samples_per_sec']:>11,} samples/s  {x['points_returned']:,} points out"
            )
    return EXIT_OK


def _harness_exit(report: dict, failed: bool, args: argparse.Namespace, lines: list[str]) -> int:
    if args.json:
        _emit_json(report)
    else:
        for line in lines:
            print(line)
        for example in report.get("examples") or report.get("failures") or []:
            print(f"  {example}")
    return EXIT_FINDINGS if failed else EXIT_OK


def cmd_crashtest(args: argparse.Namespace) -> int:
    from chronodb.crashtest import run_many

    seeds = range(args.first_seed, args.first_seed + args.seeds)
    report = run_many(seeds, bug=args.bug, ops=args.ops, workers=args.workers)
    failed = report["seeds_with_violations"] > 0
    phases = ", ".join(f"{k} {v:,}" for k, v in report["power_cuts_by_phase"].items())
    lines = [
        f"{report['seeds']:,} scenarios, {report['power_cuts']:,} power cuts ({phases})",
        f"{report['acknowledged_samples']:,} acknowledged samples in "
        f"{report['acknowledged_batches']:,} batches; {report['samples_compared']:,} samples "
        f"compared after {report['recovery_checks']:,} recoveries",
        f"{report['blocks_written']:,} blocks written, {report['compactions']:,} compactions, "
        f"{report['blocks_deleted_by_retention']:,} blocks expired, "
        f"{report['torn_log_tails_repaired']:,} torn log tails repaired",
        (
            f"FAILED: {report['seeds_with_violations']:,} scenarios broke a guarantee "
            f"(first: seed {report['first_failing_seed']})"
            if failed
            else "no acknowledged sample lost, no phantom sample, no half-applied batch"
        ),
    ]
    return _harness_exit(report, failed, args, lines)


def cmd_difftest(args: argparse.Namespace) -> int:
    from chronodb.difftest import run_many

    seeds = range(args.first_seed, args.first_seed + args.seeds)
    report = run_many(seeds, queries=args.queries, bug=args.bug, workers=args.workers)
    failed = report["seeds_with_mismatches"] > 0
    lines = [
        f"{report['seeds']:,} databases ({report['series']:,} series, "
        f"{report['samples_written']:,} samples, {report['blocks_at_query_time']:,} blocks, "
        f"{report['reopens']:,} reopens)",
        f"{report['queries']:,} queries ({report['queries_with_results']:,} with results), "
        f"{report['points_compared']:,} result points compared with the reference",
        (
            f"FAILED: {report['seeds_with_mismatches']:,} databases gave a different answer "
            f"(first: seed {report['first_failing_seed']})"
            if failed
            else "0 mismatches"
        ),
    ]
    return _harness_exit(report, failed, args, lines)


def cmd_codectest(args: argparse.Namespace) -> int:
    from chronodb.codectest import run

    report = run(range(args.first_seed, args.first_seed + args.seeds), bug=args.bug)
    lines = [
        f"{report['chunks']:,} chunks, {report['samples']:,} samples encoded and decoded",
        "FAILED: the codec changed data"
        if report["failed"]
        else "every sample came back bit for bit",
    ]
    return _harness_exit(report, report["failed"], args, lines)


# -- parser -----------------------------------------------------------------------


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="chronodb",
        description="A small time-series database with Gorilla compression.",
    )
    parser.add_argument("--version", action="version", version=f"chronodb {__version__}")
    sub = parser.add_subparsers(dest="command", metavar="COMMAND")

    def add(name: str, fn, text: str) -> argparse.ArgumentParser:  # type: ignore[no-untyped-def]
        p = sub.add_parser(name, help=text, description=text)
        p.set_defaults(fn=fn)
        return p

    def precision(p: argparse.ArgumentParser) -> None:
        p.add_argument(
            "--precision",
            choices=sorted(PRECISIONS),
            default="ns",
            help="unit of the timestamps in the input (default: ns, as in InfluxDB)",
        )

    p = add("ingest", cmd_ingest, "Write line-protocol samples from a file (or - for stdin).")
    p.add_argument("db", help="database directory (created if missing)")
    p.add_argument("file", nargs="?", default="-", help="line-protocol file, or - (default)")
    precision(p)
    p.add_argument(
        "--batch",
        type=_positive,
        default=5000,
        metavar="LINES",
        help="lines per commit; each commit is one fsync (default: 5000)",
    )
    p.add_argument(
        "--no-sync",
        action="store_true",
        help="do not fsync each commit: faster, but a crash can lose recent writes",
    )
    p.add_argument(
        "--block-range",
        type=_duration,
        metavar="DURATION",
        help="time covered by one block, e.g. 2h or 1d (new databases only; default 2h)",
    )
    p.add_argument(
        "--chunk-samples",
        type=_chunk_size,
        metavar="N",
        help="samples per compressed chunk (new databases only; default 120)",
    )
    p.add_argument(
        "--retention",
        type=_duration,
        metavar="DURATION",
        help="delete blocks older than this, measured from the newest sample",
    )
    p.add_argument(
        "--max-errors",
        type=_non_negative,
        default=5,
        metavar="N",
        help="how many bad lines to print (default: 5)",
    )
    p.add_argument("--json", action="store_true", help="print the summary as JSON")

    p = add("query", cmd_query, "Run a query. Without --step: the stored samples of a selector.")
    p.add_argument("db")
    p.add_argument("expr", help='for example: avg_over_time(temperature{site="x"}[1h])')
    p.add_argument(
        "--start",
        type=_when,
        metavar="TIME",
        help="milliseconds since 1970 or 2014-07-01T00:00:00Z (default: oldest sample)",
    )
    p.add_argument("--end", type=_when, metavar="TIME", help="(default: newest sample)")
    p.add_argument(
        "--step",
        type=_duration,
        metavar="DURATION",
        help="evaluate the expression every DURATION from start to end",
    )
    p.add_argument(
        "--lookback",
        type=_duration,
        default=DEFAULT_LOOKBACK,
        metavar="DURATION",
        help="how old a sample may be and still count as current (default: 5m)",
    )
    p.add_argument(
        "--limit",
        type=_non_negative,
        default=10,
        metavar="N",
        help="points to print per series, 0 for all (default: 10)",
    )
    fmt = p.add_mutually_exclusive_group()
    fmt.add_argument("--json", action="store_true")
    fmt.add_argument("--csv", action="store_true")

    p = add("series", cmd_series, "List the series in the database.")
    p.add_argument("db")
    p.add_argument("selector", nargs="?", help='optional filter, for example {host="a"}')
    p.add_argument("--json", action="store_true")

    p = add("stats", cmd_stats, "Show sizes, counts and bytes per sample.")
    p.add_argument("db")
    p.add_argument(
        "--blocks",
        type=_non_negative,
        default=10,
        metavar="N",
        help="how many blocks to list (default: 10)",
    )
    p.add_argument("--json", action="store_true")

    p = add("flush", cmd_flush, "Write everything still in memory to blocks.")
    p.add_argument("db")
    p.add_argument("--compact", action="store_true", help="also run compaction afterwards")

    p = add("compact", cmd_compact, "Merge blocks that are due, and apply retention.")
    p.add_argument("db")
    p.add_argument("--retention", type=_duration, metavar="DURATION")

    p = add("verify", cmd_verify, "Check every checksum in the database. Changes nothing.")
    p.add_argument("db")
    p.add_argument("--json", action="store_true")

    p = add("serve", cmd_serve, "Serve /write and /query over HTTP on this machine only.")
    p.add_argument("db")
    p.add_argument("--host", default="127.0.0.1", help="loopback address (default: 127.0.0.1)")
    p.add_argument("--port", type=_port, default=8428, help="0 picks a free port (default: 8428)")
    p.add_argument("--retention", type=_duration, metavar="DURATION")
    p.add_argument("--no-sync", action="store_true")
    p.add_argument("--verbose", action="store_true", help="log each request to stderr")

    p = add("measure", cmd_measure, "Compress a line-protocol file and show where the bits go.")
    p.add_argument("file")
    precision(p)
    p.add_argument("--chunk-samples", type=_chunk_size, default=120, metavar="N")
    p.add_argument(
        "--unit",
        choices=["ms", "s"],
        default="ms",
        help="store timestamps as milliseconds (default) or whole seconds",
    )
    p.add_argument("--json", action="store_true")

    p = add("bench", cmd_bench, "Measure ingest and query throughput on a line-protocol file.")
    p.add_argument("file")
    precision(p)
    p.add_argument("--dir", help="where to build the database (default: a temporary directory)")
    p.add_argument("--batch", type=_positive, default=5000, metavar="LINES")
    p.add_argument("--block-range", type=_duration, metavar="DURATION")
    p.add_argument("--max-lines", type=_positive, metavar="N", help="use only the first N lines")
    p.add_argument("--no-sync", action="store_true")
    p.add_argument("--json", action="store_true")

    def harness(p: argparse.ArgumentParser, seeds: int) -> None:
        p.add_argument("--seeds", type=_positive, default=seeds, metavar="N")
        p.add_argument("--first-seed", type=_non_negative, default=0, metavar="N")
        p.add_argument("--json", action="store_true")
        p.add_argument("--bug", choices=sorted(faults.KNOWN), help=argparse.SUPPRESS)

    p = add("crashtest", cmd_crashtest, "Cut the power at random points and check nothing is lost.")
    harness(p, 200)
    p.add_argument(
        "--ops",
        type=_positive,
        default=120,
        metavar="N",
        help="operations per scenario (default: 120)",
    )
    p.add_argument("--workers", type=_workers, default=1, metavar="N")

    p = add(
        "difftest", cmd_difftest, "Compare random queries with a naive reference implementation."
    )
    harness(p, 20)
    p.add_argument(
        "--queries",
        type=_positive,
        default=200,
        metavar="N",
        help="queries per database (default: 200)",
    )
    p.add_argument("--workers", type=_workers, default=1, metavar="N")

    p = add("codectest", cmd_codectest, "Round-trip random chunks through the codec.")
    harness(p, 200)
    return parser


def main(argv: list[str] | None = None) -> int:
    for stream in (sys.stdout, sys.stderr):
        if hasattr(stream, "reconfigure"):
            # Label values can hold any Unicode; never crash printing them.
            stream.reconfigure(encoding="utf-8", errors="backslashreplace")
    parser = build_parser()
    args = parser.parse_args(argv)
    if not getattr(args, "fn", None):
        parser.print_help(sys.stderr)
        return EXIT_USAGE
    try:
        return args.fn(args)
    except (UsageError, QueryError) as exc:
        print(f"chronodb: error: {exc}", file=sys.stderr)
        return EXIT_USAGE
    except ChronoError as exc:
        print(f"chronodb: error: {exc}", file=sys.stderr)
        return EXIT_CANNOT_RUN
    except BrokenPipeError:
        # The reader (head, less) went away; that is not an error.
        try:
            sys.stdout = open(os.devnull, "w", encoding="utf-8")  # noqa: SIM115
        except OSError:
            pass
        return EXIT_OK
    except OSError as exc:
        print(f"chronodb: error: {exc.strerror or exc}", file=sys.stderr)
        return EXIT_CANNOT_RUN
    except KeyboardInterrupt:
        print("chronodb: interrupted", file=sys.stderr)
        return EXIT_INTERRUPTED
