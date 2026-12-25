"""Query evaluation.

A range query evaluates an expression at every step from ``start`` to
``end``. The rules, which the differential tester checks against an
independent naive implementation (``reference.py``):

* A bare selector gives, for each matching series, its newest sample at or
  before the step time, as long as that sample is newer than ``step time -
  lookback`` (five minutes by default).
* ``f(sel[w])`` looks at the samples with ``t - w < time <= t``: the window
  is open on the left and closed on the right. With no samples in the
  window the series has no value at that step.
* ``rate`` and ``increase`` need two samples. A value lower than the one
  before it is taken as a counter reset, and counted as an increase from
  zero. ``rate`` divides by the seconds between the first and last sample in
  the window. (Prometheus instead extrapolates to the window edges; see the
  README.)
* ``quantile_over_time(q, ...)`` sorts the window and interpolates linearly
  between the two nearest ranks, at rank ``q * (n - 1)``.
* Sums use ``math.fsum``, so they are correctly rounded and do not depend on
  the order of the samples.
* A function result loses its metric name. An aggregation keeps only the
  ``by`` labels.
"""

from __future__ import annotations

import math
from bisect import bisect_right
from dataclasses import dataclass

from chronodb import faults
from chronodb.db import DB
from chronodb.errors import QueryError
from chronodb.labels import METRIC, Labels
from chronodb.ql import Aggregate, Call, Expr, Selector, parse

DEFAULT_LOOKBACK = 300_000
MAX_STEPS = 11_000
MAX_POINTS = 5_000_000

# One series in a result: its labels and, per step, a value or None.
Row = tuple[Labels, list[float | None]]


@dataclass
class Series:
    labels: dict[str, str]
    points: list[tuple[int, float]]


def _sum(values: list[float]) -> float:
    try:
        return math.fsum(values)
    except (OverflowError, ValueError):
        # Infinities of both signs, or a sum too large for a float. Plain
        # left-to-right addition gives the IEEE answer (inf or nan) without
        # raising. (Not the built-in sum(): from Python 3.12 it compensates
        # for rounding, and its answer here could differ between versions.)
        total = 0.0
        for v in values:
            total += v
        return total


def _min(values: list[float]) -> float:
    real = [v for v in values if v == v]
    return min(real) if real else math.nan


def _max(values: list[float]) -> float:
    real = [v for v in values if v == v]
    return max(real) if real else math.nan


def _quantile(q: float, values: list[float]) -> float:
    if any(v != v for v in values):
        return math.nan
    ordered = sorted(values)
    rank = q * (len(ordered) - 1)
    low = math.floor(rank)
    high = min(low + 1, len(ordered) - 1)
    weight = rank - low
    return ordered[low] * (1 - weight) + ordered[high] * weight


def _increase(values: list[float]) -> float:
    ignore_resets = faults.on("rate-ignore-reset")
    steps = []
    prev = values[0]
    for v in values[1:]:
        steps.append(v if v < prev and not ignore_resets else v - prev)
        prev = v
    return _sum(steps)


def _window_value(call: Call, ts: list[int], vs: list[float], lo: int, hi: int) -> float | None:
    func = call.func
    n = hi - lo
    if n <= 0:
        return None
    if func == "count_over_time":
        return float(n)
    if func == "last_over_time":
        return vs[hi - 1]
    window = vs[lo:hi]
    if func == "sum_over_time":
        return _sum(window)
    if func == "avg_over_time":
        return _sum(window) / n
    if func == "min_over_time":
        return _min(window)
    if func == "max_over_time":
        return _max(window)
    if func == "quantile_over_time":
        return _quantile(call.param or 0.0, window)
    # rate / increase
    if n < 2:
        return None
    grown = _increase(window)
    if func == "increase":
        return grown
    return grown / ((ts[hi - 1] - ts[lo]) / 1000)


_AGG = {
    "sum": _sum,
    "min": _min,
    "max": _max,
    "avg": lambda values: _sum(values) / len(values),
    "count": lambda values: float(len(values)),
}


def _drop_name(labels: Labels) -> Labels:
    return tuple(pair for pair in labels if pair[0] != METRIC)


def _evaluate(db: DB, node: Expr, steps: range, lookback: int) -> list[Row]:
    if isinstance(node, Selector):
        span = lookback
        if faults.on("stale-lookback"):
            span = 1 << 62
        data = db.select(list(node.matchers), steps[0] - span + 1, steps[-1])
        rows: list[Row] = []
        for labels, ts, vs in data:
            out: list[float | None] = []
            for t in steps:
                i = bisect_right(ts, t) - 1
                out.append(vs[i] if i >= 0 and ts[i] > t - span else None)
            if any(v is not None for v in out):
                rows.append((labels, out))
        return rows

    if isinstance(node, Call):
        window = node.window
        closed_left = faults.on("window-closed-left")
        data = db.select(
            list(node.selector.matchers), steps[0] - window + (0 if closed_left else 1), steps[-1]
        )
        rows = []
        seen: set[Labels] = set()
        for labels, ts, vs in data:
            out = []
            for t in steps:
                edge = t - window - 1 if closed_left else t - window
                out.append(_window_value(node, ts, vs, bisect_right(ts, edge), bisect_right(ts, t)))
            if any(v is not None for v in out):
                key = _drop_name(labels)
                if key in seen:
                    raise QueryError(
                        f"{node.func}() would return two series with the same labels "
                        f"{dict(key)}; select one metric name"
                    )
                seen.add(key)
                rows.append((key, out))
        rows.sort(key=lambda row: row[0])
        return rows

    if isinstance(node, Aggregate):
        inner = _evaluate(db, node.expr, steps, lookback)
        groups: dict[Labels, list[list[float | None]]] = {}
        by = set(node.by)
        for labels, values in inner:
            key = tuple(pair for pair in labels if pair[0] in by)
            groups.setdefault(key, []).append(values)
        combine = _AGG[node.op]
        rows = []
        for key in sorted(groups):
            members = groups[key]
            out = []
            for i in range(len(steps)):
                present = [m[i] for m in members if m[i] is not None]
                out.append(combine(present) if present else None)  # type: ignore[arg-type]
            rows.append((key, out))
        return rows

    raise QueryError(f"cannot evaluate {node!r}")


def make_steps(start: int, end: int, step: int) -> range:
    if not all(type(x) is int for x in (start, end, step)):
        raise QueryError("start, end and step must be whole milliseconds")
    if step <= 0:
        raise QueryError("step must be more than zero")
    if end < start:
        raise QueryError("the end time is before the start time")
    steps = range(start, end + 1, step)
    if len(steps) > MAX_STEPS:
        raise QueryError(
            f"{len(steps)} steps is more than the limit of {MAX_STEPS}; "
            "use a larger step or a shorter time range"
        )
    return steps


def query_range(
    db: DB,
    query: str | Expr,
    start: int,
    end: int,
    step: int,
    lookback: int = DEFAULT_LOOKBACK,
) -> list[Series]:
    """Evaluate ``query`` at start, start+step, ... up to end (milliseconds)."""
    if lookback <= 0:
        raise QueryError("lookback must be more than zero")
    tree = parse(query) if isinstance(query, str) else query
    steps = make_steps(start, end, step)
    rows = _evaluate(db, tree, steps, lookback)
    if len(rows) * len(steps) > MAX_POINTS:
        raise QueryError(
            f"the result has {len(rows)} series x {len(steps)} steps, more than "
            f"the limit of {MAX_POINTS} points; narrow the query"
        )
    return [
        Series(dict(labels), [(t, v) for t, v in zip(steps, values, strict=True) if v is not None])
        for labels, values in rows
    ]


def query_instant(
    db: DB, query: str | Expr, at: int, lookback: int = DEFAULT_LOOKBACK
) -> list[Series]:
    """Evaluate ``query`` at one moment."""
    return query_range(db, query, at, at, 1, lookback)


def query_raw(db: DB, query: str | Expr, start: int, end: int) -> list[Series]:
    """Stored samples, untouched, of the series a plain selector matches."""
    tree = parse(query) if isinstance(query, str) else query
    if not isinstance(tree, Selector):
        raise QueryError(
            "without a step only a plain selector can be queried; give a step to evaluate functions"
        )
    if type(start) is not int or type(end) is not int:
        raise QueryError("start and end must be whole milliseconds")
    if end < start:
        raise QueryError("the end time is before the start time")
    data = db.select(list(tree.matchers), start, end)
    if sum(len(ts) for _, ts, _ in data) > MAX_POINTS:
        raise QueryError(f"more than {MAX_POINTS} samples match; narrow the time range")
    return [Series(dict(labels), list(zip(ts, vs, strict=True))) for labels, ts, vs in data]
