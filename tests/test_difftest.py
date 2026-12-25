from __future__ import annotations

import pytest

from chronodb import difftest, faults
from chronodb.ql import Call, Selector, parse
from chronodb.reference import Reference

from .conftest import lab


def test_engine_agrees_with_the_reference():
    report = difftest.run_many(range(12), queries=120)
    assert report["seeds_with_mismatches"] == 0, report["examples"]
    assert report["queries"] == 12 * 120
    assert report["queries_with_results"] > report["queries"] // 2
    assert report["points_compared"] > 20_000
    assert report["blocks_at_query_time"] > 10 and report["reopens"] > 0
    # Every kind of query was exercised.
    kinds = report["queries_by_kind"]
    for kind in ("selector", "raw samples", "rate", "increase", "quantile_over_time",
                 "avg_over_time", "sum_over_time", "min_over_time", "max_over_time",
                 "count_over_time", "last_over_time", "sum by", "avg by", "min by", "max by",
                 "count by"):  # fmt: skip
        assert kinds.get(kind, 0) > 5, kind


@pytest.mark.parametrize(
    "bug",
    ["window-closed-left", "rate-ignore-reset", "stale-lookback", "compact-drop-last",
     "xor-window", "dod-boundary"],
)  # fmt: skip
def test_planted_bugs_are_caught(bug):
    report = difftest.run_many(range(12), queries=120, bug=bug)
    assert report["seeds_with_mismatches"] >= 2, report
    assert report["first_failing_seed"] is not None and report["examples"]
    assert not faults.ACTIVE


def test_storage_only_bugs_are_invisible_to_queries():
    """A missing fsync changes nothing unless the power fails; that is the crash harness's job."""
    assert (
        difftest.run_many(range(4), queries=50, bug="skip-wal-fsync")["seeds_with_mismatches"] == 0
    )


def test_deterministic_and_parallel():
    a = difftest.run_many(range(4), queries=40)
    b = difftest.run_many(range(4), queries=40, workers=2)
    a.pop("seconds")
    b.pop("seconds")
    assert a == b


def test_reference_on_a_hand_worked_example():
    """The reference is the yardstick, so check it against arithmetic done by hand."""
    ref = Reference()
    series = lab("c", host="a")
    for t, v in [(0, 1.0), (10_000, 4.0), (20_000, 2.0), (30_000, 6.0)]:
        ref.append(series, t, v)
    ref.append(lab("c", host="b"), 30_000, 10.0)

    def at(text, t, lookback=300_000):
        return ref.query_range(parse(text), t, t, 1, lookback)

    assert at("c", 25_000) == {series: [(25_000, 2.0)]}
    assert at("c", 25_000, lookback=5000) == {}
    key = (("host", "a"),)
    # (0, 30 s]: 4, 2, 6 -> +(-2 is a reset, counts 2) + 4 = 6 over 20 s
    assert at('increase(c{host="a"}[30s])', 30_000) == {key: [(30_000, 6.0)]}
    assert at('rate(c{host="a"}[30s])', 30_000) == {key: [(30_000, 0.3)]}
    assert at('sum_over_time(c{host="a"}[30s])', 30_000) == {key: [(30_000, 12.0)]}
    assert at('quantile_over_time(0.5, c{host="a"}[40s])', 30_000) == {key: [(30_000, 3.0)]}
    assert at("sum(c)", 30_000) == {(): [(30_000, 16.0)]}
    assert at("max by (host) (c)", 30_000) == {
        key: [(30_000, 6.0)],
        (("host", "b"),): [(30_000, 10.0)],
    }
    ref.drop_before(20_000)
    assert at("count_over_time(c[1h])", 30_000)[key] == [(30_000, 2.0)]


def test_generated_queries_always_parse_back():
    import random

    rng = random.Random(1)
    known = [lab("requests_total", host="a", zone="eu-1"), lab("temperature", host="東京")]
    for _ in range(500):
        tree = difftest._expression(rng, known)
        assert parse(str(tree)) == tree
        if isinstance(tree, Call):
            assert isinstance(tree.selector, Selector)
