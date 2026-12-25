"""Differential tester for queries.

For each seed: invent some series, write them through the real engine (log,
head, blocks, compaction, close and reopen at random points) and, in step,
into the naive ``Reference``. Then generate random queries and run each one
on both. Every point of every result must be equal bit for bit.

The engine gets query *text*; the reference gets the expression tree the
text was rendered from. So the parser, the label index, chunk encoding and
decoding, block and head merging, window selection and every function are
all on the engine's side of the comparison only.
"""

from __future__ import annotations

import random
import time
from concurrent.futures import ProcessPoolExecutor
from dataclasses import dataclass, field

from chronodb import faults
from chronodb.db import DB, Options
from chronodb.engine import query_range, query_raw
from chronodb.errors import ChronoError
from chronodb.fs import MemFileSystem
from chronodb.gorilla import float_to_bits
from chronodb.labels import METRIC, Labels, Matcher, make_labels
from chronodb.ql import AGGREGATES, RANGE_FUNCS, Aggregate, Call, Expr, Selector
from chronodb.reference import Reference

HOSTS = ["a", "b", "c", "web-1", "zürich", "東京"]
ZONES = ["eu-1", "eu-2", "us-1", ""]  # "" means the series has no zone label
METRICS = ["requests_total", "temperature", "queue_depth"]
WINDOWS = [1000, 5000, 15_000, 60_000, 300_000, 900_000, 3_600_000, 7_200_000]


@dataclass
class DiffResult:
    seed: int
    mismatches: list[str] = field(default_factory=list)
    queries: int = 0
    answered: int = 0  # queries whose result was not empty
    points: int = 0
    samples: int = 0
    series: int = 0
    by_kind: dict[str, int] = field(default_factory=dict)
    blocks: int = 0
    reopens: int = 0


def _make_series(rng: random.Random, t0: int) -> dict[Labels, list[tuple[int, float]]]:
    out: dict[Labels, list[tuple[int, float]]] = {}
    duration = rng.choice([600_000, 3_600_000, 6 * 3_600_000])
    for _ in range(rng.randrange(3, 11)):
        metric = rng.choice(METRICS)
        pairs = {METRIC: metric, "host": rng.choice(HOSTS)}
        zone = rng.choice(ZONES)
        if zone:
            pairs["zone"] = zone
        labels = make_labels(pairs)
        if labels in out:
            continue
        interval = rng.choice([1000, 5000, 15_000, 60_000])
        jitter = rng.choice([0, 0, 1, 50])
        count = min(900, max(5, duration // interval))
        # Short series start anywhere inside the run, so they overlap others.
        t = t0 + rng.randrange(0, max(1, duration - count * interval) + 4 * interval)
        value = float(rng.randrange(1000))
        samples = []
        for _ in range(count):
            samples.append((t, value))
            t += interval + (rng.randrange(-jitter, jitter + 1) if jitter else 0)
            if rng.random() < 0.02:
                t += interval * rng.randrange(2, 40)  # a gap
            if metric == "requests_total":
                if rng.random() < 0.03:
                    value = float(rng.randrange(5))  # counter reset
                else:
                    value += rng.choice([0.0, 1.0, 3.0, 17.0, 0.25])
            elif metric == "temperature":
                value = round(value * 0.9 + rng.uniform(-30, 45) * 0.1, rng.choice([1, 2, 6]))
            else:
                value = float(rng.choice([0, 0, 1, 2, 5, 1000, -3, 10**12]))
        out[labels] = samples
    return out


def _selector(rng: random.Random, need_name: bool, known: list[Labels]) -> Selector:
    matchers = []
    # Usually aim at a series that exists, so most queries return something.
    target = dict(rng.choice(known)) if rng.random() < 0.8 else {}
    if need_name or rng.random() < 0.8:
        name = target.get(METRIC) or rng.choice([*METRICS, "missing_metric"])
        matchers.append(Matcher(METRIC, "=", name))
    for _ in range(rng.choice([0, 0, 1, 1, 2])):
        roll = rng.random()
        if roll < 0.35:
            matchers.append(Matcher("host", "=", target.get("host") or rng.choice(HOSTS)))
        elif roll < 0.5:
            pattern = rng.choice(["a|b", "web-.*", ".*", "[a-c]", "東.*", ".+"])
            matchers.append(Matcher("host", "=~", pattern))
        elif roll < 0.6:
            matchers.append(Matcher("host", "!=", rng.choice(HOSTS)))
        elif roll < 0.7:
            matchers.append(
                Matcher("zone", "=~", rng.choice(["eu-.*", "us-1|eu-2", "eu-[12]", ".*"]))
            )
        elif roll < 0.8:
            matchers.append(Matcher("zone", "!~", "eu-.*"))
        elif roll < 0.9:
            matchers.append(Matcher("zone", rng.choice(["=", "!="]), ""))
        else:
            matchers.append(Matcher("zone", "=", target.get("zone") or rng.choice(ZONES[:3])))
    if not any(not m.matches("") for m in matchers):
        matchers.append(Matcher("host", "!=", ""))
    return Selector(tuple(matchers))


def _expression(rng: random.Random, known: list[Labels], depth: int = 0) -> Expr:
    roll = rng.random()
    if roll < 0.2:
        return _selector(rng, False, known)
    if roll < 0.65 or depth >= 2:
        func = rng.choice(RANGE_FUNCS)
        param = None
        if func == "quantile_over_time":
            param = rng.choice([0.0, 0.5, 0.9, 0.99, 1.0, round(rng.random(), 3)])
        return Call(func, _selector(rng, True, known), rng.choice(WINDOWS), param)
    by = tuple(sorted(rng.sample(["host", "zone", "nope"], rng.randrange(0, 3))))
    return Aggregate(rng.choice(AGGREGATES), by, _expression(rng, known, depth + 1))


def _kind(node: Expr) -> str:
    if isinstance(node, Selector):
        return "selector"
    if isinstance(node, Call):
        return node.func
    return f"{node.op} by"


def run_seed(seed: int, queries: int = 200, bug: str | None = None) -> DiffResult:
    with faults.planted(bug):
        result = DiffResult(seed)
        try:
            _run(seed, queries, result)
        except ChronoError as exc:
            result.mismatches.append(f"seed {seed}: the engine failed: {exc}")
        return result


def _run(seed: int, queries: int, result: DiffResult) -> None:
    rng = random.Random(seed)
    fs = MemFileSystem(seed)
    options = Options(
        block_range=rng.choice([60_000, 600_000, 3_600_000]),
        max_chunk_samples=rng.choice([4, 16, 120]),
        wal_segment_bytes=rng.choice([4096, 1 << 20]),
        chunk_cache=rng.choice([0, 8, 4096]),
    )
    t0 = rng.choice([0, 1_700_000_000_000, -86_400_000])
    data = _make_series(rng, t0)
    result.series = len(data)
    ref = Reference()
    stream = sorted((t, labels, v) for labels, samples in data.items() for t, v in samples)
    result.samples = len(stream)

    db = DB.open(fs=fs, options=options)
    try:
        pos = 0
        while pos < len(stream):
            end = min(len(stream), pos + rng.randrange(1, 400))
            # Never split samples that share a timestamp across two batches.
            while end < len(stream) and stream[end][0] == stream[end - 1][0]:
                end += 1
            batch = [(labels, t, v) for t, labels, v in stream[pos:end]]
            # Sometimes resend an old sample; it must be refused, and counted.
            extra_dup = extra_old = 0
            if pos and rng.random() < 0.2:
                t, labels, v = stream[rng.randrange(pos)]
                newest = max(x[0] for x in ref.data[labels])
                if t == newest and not any(lb == labels for lb, _, _ in batch):
                    batch.insert(0, (labels, t, v))
                    extra_dup = 1
                elif t < newest:
                    batch.insert(0, (labels, t, v + 1.0))
                    extra_old = 1
            outcome = db.append(batch)
            refused = outcome.out_of_order + outcome.too_old
            if (
                outcome.accepted != end - pos
                or outcome.duplicate != extra_dup
                or refused != extra_old
            ):
                result.mismatches.append(
                    f"seed {seed}: append accepted {outcome.accepted} of {end - pos}, "
                    f"{outcome.duplicate} duplicate, {refused} refused; expected "
                    f"{extra_dup} duplicate and {extra_old} refused"
                )
                return
            for t, labels, v in stream[pos:end]:
                ref.append(labels, t, v)
            pos = end
            roll = rng.random()
            if roll < 0.03:
                db.flush()
            elif roll < 0.06:
                db.compact()
            elif roll < 0.10:
                db.close()
                db = DB.open(fs=fs, options=options)
                result.reopens += 1
        if rng.random() < 0.5:
            db.close()
            db = DB.open(fs=fs, options=options)
            result.reopens += 1
        result.blocks = len(db.stats()["blocks"])

        known = sorted(data)
        low = min(t for t, _, _ in stream)
        high = max(t for t, _, _ in stream)
        for _ in range(queries):
            start = rng.randrange(low - 60_000, high + 1)
            if rng.random() < 0.5:
                # Start exactly on a stored sample, so window edges land on
                # samples and off-by-one mistakes at the edges show up.
                start = rng.choice(stream)[0] + rng.choice([0, 0, 1, -1])
            span = rng.choice([0, 60_000, 600_000, 3_600_000, high - low, high - low])
            end = start + rng.randrange(span // 2, span + 1)
            step = max(1, (end - start) // rng.randrange(1, 60)) if end > start else 1
            if rng.random() < 0.5:
                step = rng.choice([1000, 5000, 15_000, 60_000, 300_000])
                end = min(end, start + step * 60)
            lookback = rng.choice([1000, 60_000, 300_000, 300_000, 3_600_000])

            if rng.random() < 0.1:
                selector = _selector(rng, False, known)
                text = str(selector)
                kind = "raw samples"
                try:
                    got = {
                        tuple(sorted(s.labels.items())): s.points
                        for s in query_raw(db, text, start, end)
                    }
                except ChronoError as exc:
                    result.mismatches.append(f"seed {seed}: {text!r} failed: {exc}")
                    break
                want = {
                    key: [(t, v) for t, v in samples if start <= t <= end]
                    for key, samples in ref.data.items()
                    if all(m.matches(dict(key).get(m.name, "")) for m in selector.matchers)
                }
                want = {k: v for k, v in want.items() if v}
            else:
                tree = _expression(rng, known)
                text = str(tree)
                kind = _kind(tree)
                try:
                    got = {
                        tuple(sorted(s.labels.items())): s.points
                        for s in query_range(db, text, start, end, step, lookback)
                    }
                except ChronoError as exc:
                    result.mismatches.append(f"seed {seed}: {text!r} failed: {exc}")
                    break
                want = ref.query_range(tree, start, end, step, lookback)
            result.queries += 1
            result.by_kind[kind] = result.by_kind.get(kind, 0) + 1
            problem = _compare(got, want)
            points = sum(len(p) for p in want.values())
            result.points += points
            if points:
                result.answered += 1
            if problem:
                result.mismatches.append(
                    f"seed {seed}: {text}  start={start} end={end} step={step} "
                    f"lookback={lookback}: {problem}"
                )
                break
    finally:
        db.close()


def _compare(got: dict, want: dict) -> str | None:
    if set(got) != set(want):
        only_engine = sorted(set(got) - set(want))[:1]
        only_ref = sorted(set(want) - set(got))[:1]
        return (
            f"different series: engine has {len(got)}, reference has {len(want)} "
            f"(only in engine: {only_engine}, only in reference: {only_ref})"
        )
    for key in sorted(want):
        a, b = got[key], want[key]
        if [t for t, _ in a] != [t for t, _ in b]:
            return (
                f"{dict(key)}: engine has {len(a)} points, reference has {len(b)}, "
                "or at different times"
            )
        for (t, x), (_, y) in zip(a, b, strict=True):
            if float_to_bits(x) != float_to_bits(y):
                return f"{dict(key)} at t={t}: engine says {x!r}, reference says {y!r}"
    return None


def _worker(args: tuple[int, int, str | None]) -> DiffResult:
    return run_seed(*args)


def run_many(seeds: range, queries: int = 200, bug: str | None = None, workers: int = 1) -> dict:
    started = time.perf_counter()
    jobs = [(seed, queries, bug) for seed in seeds]
    if workers > 1 and len(jobs) > 1:
        with ProcessPoolExecutor(max_workers=workers) as pool:
            results = list(pool.map(_worker, jobs))
    else:
        results = [_worker(job) for job in jobs]
    kinds: dict[str, int] = {}
    for r in results:
        for kind, count in r.by_kind.items():
            kinds[kind] = kinds.get(kind, 0) + count
    failed = [r for r in results if r.mismatches]
    return {
        "bug": bug or "none",
        "seeds": len(results),
        "seeds_with_mismatches": len(failed),
        "first_failing_seed": failed[0].seed if failed else None,
        "examples": [r.mismatches[0] for r in failed[:5]],
        "queries": sum(r.queries for r in results),
        "queries_with_results": sum(r.answered for r in results),
        "points_compared": sum(r.points for r in results),
        "queries_by_kind": dict(sorted(kinds.items())),
        "samples_written": sum(r.samples for r in results),
        "series": sum(r.series for r in results),
        "blocks_at_query_time": sum(r.blocks for r in results),
        "reopens": sum(r.reopens for r in results),
        "seconds": round(time.perf_counter() - started, 2),
    }
