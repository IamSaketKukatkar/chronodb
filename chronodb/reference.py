"""A naive reference implementation of the query rules.

This exists only to be compared with the real engine. It is written to be
obviously right rather than fast, and it shares as little as possible with
the engine:

* It keeps every sample in a plain dict of lists. No log, no chunks, no
  compression, no blocks, no label index, no cache.
* It finds series by testing every series against every matcher.
* It finds a window by testing every sample of the series against the
  window's two edges, once per step.
* It adds numbers with exact fractions, not ``math.fsum``.
* It evaluates the expression tree the test generator built, not query
  text, so the engine's parser is part of what is being checked.

What it does share with the engine: Python's ``re`` module for regular
expressions, and the written definitions of each function (see
``engine.py``). If a definition itself is wrong, both sides are wrong
together; the unit tests check the definitions against hand-worked examples.
"""

from __future__ import annotations

import math
import re
from fractions import Fraction

from chronodb.errors import QueryError
from chronodb.ql import Aggregate, Call, Expr, Selector

Key = tuple[tuple[str, str], ...]


def _exact_sum(values: list[float]) -> float:
    return float(sum((Fraction(v) for v in values), Fraction(0)))


def _matches(labels: Key, selector: Selector) -> bool:
    have = dict(labels)
    for m in selector.matchers:
        value = have.get(m.name, "")
        if m.op == "=":
            ok = value == m.value
        elif m.op == "!=":
            ok = value != m.value
        elif m.op == "=~":
            ok = re.fullmatch(m.value, value) is not None
        else:
            ok = re.fullmatch(m.value, value) is None
        if not ok:
            return False
    return True


class Reference:
    def __init__(self) -> None:
        self.data: dict[Key, list[tuple[int, float]]] = {}

    def append(self, labels: Key, t: int, v: float) -> None:
        self.data.setdefault(labels, []).append((t, v))

    def drop_before(self, cutoff: int) -> None:
        for key in list(self.data):
            self.data[key] = [(t, v) for t, v in self.data[key] if t >= cutoff]
            if not self.data[key]:
                del self.data[key]

    # -- evaluation: one step at a time, nothing clever ---------------------

    def _at(self, node: Expr, t: int, lookback: int) -> dict[Key, float]:
        if isinstance(node, Selector):
            out: dict[Key, float] = {}
            for labels in sorted(self.data):
                if not _matches(labels, node):
                    continue
                best = None
                for when, value in self.data[labels]:
                    if t - lookback < when <= t and (best is None or when > best[0]):
                        best = (when, value)
                if best is not None:
                    out[labels] = best[1]
            return out

        if isinstance(node, Call):
            out = {}
            for labels in sorted(self.data):
                if not _matches(labels, node.selector):
                    continue
                inside = sorted(
                    (when, value)
                    for when, value in self.data[labels]
                    if t - node.window < when <= t
                )
                value = self._call(node, inside)
                if value is None:
                    continue
                key = tuple(pair for pair in labels if pair[0] != "__name__")
                if key in out:
                    raise QueryError("two series with the same labels")
                out[key] = value
            return out

        if isinstance(node, Aggregate):
            groups: dict[Key, list[float]] = {}
            for labels, value in self._at(node.expr, t, lookback).items():
                key = tuple(pair for pair in labels if pair[0] in node.by)
                groups.setdefault(key, []).append(value)
            out = {}
            for key, values in groups.items():
                if node.op == "sum":
                    out[key] = _exact_sum(values)
                elif node.op == "avg":
                    out[key] = _exact_sum(values) / len(values)
                elif node.op == "min":
                    out[key] = min(values)
                elif node.op == "max":
                    out[key] = max(values)
                else:
                    out[key] = float(len(values))
            return out
        raise TypeError(node)

    @staticmethod
    def _call(node: Call, inside: list[tuple[int, float]]) -> float | None:
        values = [value for _, value in inside]
        if not values:
            return None
        func = node.func
        if func == "count_over_time":
            return float(len(values))
        if func == "last_over_time":
            return values[-1]
        if func == "sum_over_time":
            return _exact_sum(values)
        if func == "avg_over_time":
            return _exact_sum(values) / len(values)
        if func == "min_over_time":
            return min(values)
        if func == "max_over_time":
            return max(values)
        if func == "quantile_over_time":
            ordered = sorted(values)
            rank = node.param * (len(ordered) - 1)  # type: ignore[operator]
            below = math.floor(rank)
            above = below + 1 if below + 1 < len(ordered) else below
            share = rank - below
            return ordered[below] * (1 - share) + ordered[above] * share
        if len(values) < 2:
            return None
        gains = []
        for before, after in zip(values, values[1:], strict=False):
            gains.append(after if after < before else after - before)
        total = _exact_sum(gains)
        if func == "increase":
            return total
        return total / ((inside[-1][0] - inside[0][0]) / 1000)

    def query_range(
        self, node: Expr, start: int, end: int, step: int, lookback: int
    ) -> dict[Key, list[tuple[int, float]]]:
        result: dict[Key, list[tuple[int, float]]] = {}
        t = start
        while t <= end:
            for key, value in self._at(node, t, lookback).items():
                result.setdefault(key, []).append((t, value))
            t += step
        return result
