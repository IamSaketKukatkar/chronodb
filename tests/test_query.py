from __future__ import annotations

import math
import statistics

import pytest

from chronodb import faults
from chronodb.db import DB, Options
from chronodb.engine import MAX_STEPS, query_instant, query_range, query_raw
from chronodb.errors import QueryError
from chronodb.fs import MemFileSystem
from chronodb.labels import Matcher
from chronodb.ql import Aggregate, Call, Selector, parse

from .conftest import lab


@pytest.fixture
def qdb():
    """Small, hand-checkable data. Times are in seconds * 1000."""
    fs = MemFileSystem()
    db = DB.open(fs=fs, options=Options(block_range=60_000, max_chunk_samples=4))
    s = 1000
    rows = []
    # A counter sampled every 10 s that resets once (at t=50 s).
    for i, v in enumerate([0, 10, 20, 30, 40, 5, 15, 25, 35, 45, 55, 65]):
        rows.append((lab("requests_total", host="a", zone="eu"), i * 10 * s, float(v)))
    for i in range(12):
        rows.append((lab("requests_total", host="b", zone="eu"), i * 10 * s, float(i * 2)))
        rows.append((lab("requests_total", host="c", zone="us"), i * 10 * s, float(i * 100)))
    # A gauge with a gap between 30 s and 90 s.
    for t, v in [
        (0, 20.0),
        (10, 21.5),
        (20, 19.0),
        (30, 22.0),
        (90, 30.0),
        (100, 10.0),
        (110, 14.0),
    ]:
        rows.append((lab("temp", room="lab"), t * s, v))
    rows.sort(key=lambda r: r[1])
    db.append(rows)
    db.flush()  # part in blocks...
    db.append([(lab("temp", room="lab"), 120 * s, 16.0)])  # ...part in memory
    yield db
    db.close()


def points(result, **labels):
    for series in result:
        if series.labels == labels:
            return series.points
    raise AssertionError(f"no series {labels} in {[s.labels for s in result]}")


# --- parser -----------------------------------------------------------------------


def test_parse_tree():
    tree = parse('sum by (zone, host) (rate(requests_total{host!="c", zone=~"eu|us"}[1h30m]))')
    assert tree == Aggregate(
        "sum",
        ("host", "zone"),
        Call(
            "rate",
            Selector(
                (
                    Matcher("__name__", "=", "requests_total"),
                    Matcher("host", "!=", "c"),
                    Matcher("zone", "=~", "eu|us"),
                )
            ),
            5_400_000,
        ),
    )
    assert parse("avg(temp) by (room)") == parse("avg by (room) (temp)")
    assert parse("quantile_over_time(0.5, temp[5m])").param == 0.5
    assert parse("  temp  ") == Selector((Matcher("__name__", "=", "temp"),))
    assert parse("{room='lab'}") == parse('{room="lab"}')
    assert parse('{a="x\\"y\\\\z\\n"}').matchers[0].value == 'x"y\\z\n'
    assert parse('{__name__=~"te.*", room="lab",}') is not None  # trailing comma
    # Function and aggregation names are fine as metric names.
    assert parse("rate") == Selector((Matcher("__name__", "=", "rate"),))
    assert parse("sum{a='b'}").matchers[0].value == "sum"
    # Label names that are not identifiers go in quotes.
    tree = parse('{"vïlle 🚀"="Zürich", "ho=st"!="x"}')
    assert [m.name for m in tree.matchers] == ["vïlle 🚀", "ho=st"]
    assert parse('sum by ("vïlle 🚀", a) (temp)').by == ("a", "vïlle 🚀")


@pytest.mark.parametrize(
    "text",
    [
        "temp",
        'temp{room="lab"}',
        '{room!~"a|b",x!=""}',
        '{"vïlle 🚀"="Zürich"}',
        'sum by ("odd name", ok) (temp)',
        "rate(requests_total[5m])",
        "quantile_over_time(0.99, temp[1h])",
        "max by (host, zone) (sum_over_time(requests_total[10s]))",
        "count (avg by (zone) (requests_total))",
        '{__name__="weird name!"}',
        '{a="quote\\"back\\\\slash\\nnewline"}',
    ],
)
def test_printing_a_tree_gives_text_that_parses_to_the_same_tree(text):
    tree = parse(text)
    assert parse(str(tree)) == tree


@pytest.mark.parametrize(
    ("text", "message"),
    [
        ("", "empty"),
        ("   ", "empty"),
        ("temp{", "expected a label name but the query ended"),
        ("temp{room}", "expected one of = != =~ !~"),
        ("temp{room=lab}", "expected a quoted string"),
        ('temp{room="lab"', "expected ',' or '}'"),
        ("temp extra", "expected the end of the query but found 'extra' at position 6"),
        ("temp[5m]", "expected the end of the query"),
        ("rate(temp)", "needs a time window"),
        ("rate(temp[5])", "expected a duration such as 5m"),
        ("rate(temp[5m1h])", "longest to shortest"),
        ("rate(sum(temp)[5m])", "needs a time window"),
        ('{""="x"}', "label name is empty"),
        ("{a:b='x'}", "expected a label name"),
        ("nosuch(temp[5m])", "unknown function 'nosuch'"),
        ("quantile_over_time(temp[5m])", "expected a quantile"),
        ("quantile_over_time(1.5, temp[5m])", "between 0 and 1"),
        ("quantile_over_time(-0.1, temp[5m])", "between 0 and 1"),
        ("sum by (a, a) (temp)", "listed twice"),
        ("sum by (a) (temp) by (b)", "'by' is given twice"),
        ("sum(", "expected a metric name"),
        ('{room=~".*"}', "at least one matcher that does not match the empty string"),
        ("{}", "at least one matcher"),
        ('{room=~"("}', "bad regular expression"),
        ('temp{room="a\\qb"}', "unknown escape"),
        ("temp + temp", "unexpected character '\\+'"),
        ("temp # comment", "unexpected character"),
        ("x" * 5000, "limit is 4096"),
        ("sum(" * 20 + "temp" + ")" * 20, "nested more than"),
    ],
)
def test_parse_errors(text, message):
    with pytest.raises(QueryError, match=message):
        parse(text)


# --- selectors ----------------------------------------------------------------------


def test_instant_selector_takes_the_newest_sample_within_lookback(qdb):
    def at(seconds, lookback=300_000):
        result = query_instant(qdb, "temp", round(seconds * 1000), lookback)
        return result[0].points[0][1] if result else None

    assert at(0) == 20.0
    assert at(9.999) == 20.0
    assert at(10) == 21.5
    assert at(-0.001) is None
    assert at(89) == 22.0  # 59 s old, inside five minutes
    assert at(89, lookback=59_000) is None  # exactly lookback old: too old
    assert at(89, lookback=59_001) == 22.0
    assert at(120) == 16.0  # the sample still in memory
    assert at(1000) is None


def test_selector_range_query(qdb):
    result = query_range(qdb, 'requests_total{host=~"a|b"}', 0, 30_000, 15_000)
    assert points(result, __name__="requests_total", host="a", zone="eu") == [
        (0, 0.0),
        (15_000, 10.0),
        (30_000, 30.0),
    ]
    assert len(result) == 2
    assert query_range(qdb, "nothing_here", 0, 30_000, 15_000) == []


def test_raw_query(qdb):
    result = query_raw(qdb, "temp", 10_000, 90_000)
    assert result[0].points == [(10_000, 21.5), (20_000, 19.0), (30_000, 22.0), (90_000, 30.0)]
    assert query_raw(qdb, "temp", 31_000, 89_000) == []
    with pytest.raises(QueryError, match="only a plain selector"):
        query_raw(qdb, "rate(temp[5m])", 0, 1)
    with pytest.raises(QueryError, match="before the start"):
        query_raw(qdb, "temp", 5, 1)


# --- functions over a window ------------------------------------------------------------


def one(qdb, text, seconds):
    result = query_instant(qdb, text, round(seconds * 1000))
    assert len(result) <= 1
    return result[0].points[0][1] if result else None


def test_window_is_open_on_the_left_and_closed_on_the_right(qdb):
    # Window (0 s, 30 s]: the samples at 10, 20, 30 but not the one at 0.
    assert one(qdb, "count_over_time(temp[30s])", 30) == 3.0
    assert one(qdb, "sum_over_time(temp[30s])", 30) == 21.5 + 19.0 + 22.0
    assert one(qdb, "count_over_time(temp[30s])", 29.999) == 3.0  # 0, 10, 20
    assert one(qdb, "count_over_time(temp[30001ms])", 30) == 4.0
    assert one(qdb, "count_over_time(temp[10s])", 60) is None  # the gap
    with faults.planted("window-closed-left"):
        assert one(qdb, "count_over_time(temp[30s])", 30) == 4.0


def test_over_time_functions(qdb):
    window = [20.0, 21.5, 19.0, 22.0]
    assert one(qdb, "avg_over_time(temp[1m])", 30) == sum(window) / 4
    assert one(qdb, "min_over_time(temp[1m])", 30) == 19.0
    assert one(qdb, "max_over_time(temp[1m])", 30) == 22.0
    assert one(qdb, "last_over_time(temp[1m])", 35) == 22.0
    assert one(qdb, "sum_over_time(temp[1m])", 30) == 82.5


def test_quantile_matches_the_textbook_definition(qdb):
    window = [20.0, 21.5, 19.0, 22.0]
    assert one(qdb, "quantile_over_time(0, temp[1m])", 30) == 19.0
    assert one(qdb, "quantile_over_time(1, temp[1m])", 30) == 22.0
    assert one(qdb, "quantile_over_time(0.5, temp[1m])", 30) == statistics.median(window)
    # Python's "inclusive" method is the same linear interpolation.
    cuts = statistics.quantiles(window, n=100, method="inclusive")
    for pct in (1, 25, 33, 75, 90, 99):
        got = one(qdb, f"quantile_over_time({pct / 100}, temp[1m])", 30)
        assert got == pytest.approx(cuts[pct - 1], rel=1e-12)
    assert one(qdb, "quantile_over_time(0.9, temp[5s])", 30) == 22.0  # one sample


def test_rate_and_increase_handle_a_counter_reset(qdb):
    # host a over (0 s, 110 s]: 10 20 30 40 | 5 15 25 35 45 55 65
    # steps: +10 +10 +10, reset (counts as +5), then +10 six times = 95
    assert one(qdb, 'increase(requests_total{host="a"}[110s])', 110) == 95.0
    assert one(qdb, 'rate(requests_total{host="a"}[110s])', 110) == 95.0 / 100.0
    # No reset inside this window: 40 -> wait, (60 s, 110 s] is 15 25 35 45 55 65
    assert one(qdb, 'increase(requests_total{host="a"}[50s])', 110) == 40.0
    assert one(qdb, 'rate(requests_total{host="a"}[50s])', 110) == 40.0 / 40.0
    # One sample is not enough to see a change.
    assert one(qdb, 'rate(requests_total{host="a"}[10s])', 110) is None
    assert one(qdb, 'increase(requests_total{host="a"}[10s])', 110) is None
    with faults.planted("rate-ignore-reset"):
        assert one(qdb, 'increase(requests_total{host="a"}[110s])', 110) == 55.0


def test_function_results_lose_the_metric_name(qdb):
    result = query_instant(qdb, "max_over_time(requests_total[1m])", 60_000)
    assert [s.labels for s in result] == [
        {"host": "a", "zone": "eu"},
        {"host": "b", "zone": "eu"},
        {"host": "c", "zone": "us"},
    ]


def test_two_metrics_collapsing_to_one_label_set_is_an_error():
    fs = MemFileSystem()
    with DB.open(fs=fs) as db:
        db.append([(lab("up", host="a"), 0, 1.0), (lab("down", host="a"), 0, 0.0)])
        with pytest.raises(QueryError, match="two series with the same labels"):
            query_instant(db, 'last_over_time({host="a"}[1m])', 0)
        assert len(query_instant(db, '{host="a"}', 0)) == 2


# --- aggregation -----------------------------------------------------------------------


def test_aggregations(qdb):
    at = 60_000  # host a = 15, b = 12, c = 600
    values = {"sum": 627.0, "avg": 209.0, "min": 12.0, "max": 600.0, "count": 3.0}
    for op, want in values.items():
        result = query_instant(qdb, f"{op}(requests_total)", at)
        assert [(s.labels, s.points) for s in result] == [({}, [(at, want)])]
    result = query_instant(qdb, "sum by (zone) (requests_total)", at)
    assert [(s.labels, s.points[0][1]) for s in result] == [
        ({"zone": "eu"}, 27.0),
        ({"zone": "us"}, 600.0),
    ]
    # A "by" label nobody has groups everything together.
    result = query_instant(qdb, "count by (nope) (requests_total)", at)
    assert [(s.labels, s.points[0][1]) for s in result] == [({}, 3.0)]
    # Aggregations nest.
    assert one(qdb, "max(sum by (zone) (requests_total))", 60) == 600.0
    assert one(qdb, "count(count by (zone) (requests_total))", 60) == 2.0
    assert one(qdb, "sum by (zone) (rate(requests_total{zone='us'}[20s]))", 60) == 10.0


def test_aggregation_skips_series_with_no_value_at_a_step(qdb):
    result = query_range(qdb, "count({__name__=~'temp|requests_total'})", 0, 500_000, 100_000)
    assert result[0].points == [(0, 4.0), (100_000, 4.0), (200_000, 4.0), (300_000, 4.0),
                                (400_000, 4.0)]  # fmt: skip
    result = query_range(qdb, "count(temp)", 0, 500_000, 100_000, lookback=5000)
    assert result[0].points == [(0, 1.0), (100_000, 1.0)]


def test_sums_are_exact_whatever_the_order():
    fs = MemFileSystem()
    with DB.open(fs=fs) as db:
        values = [1e16, 1.0, -1e16, 0.5]
        db.append([(lab("x", i=str(i)), 0, v) for i, v in enumerate(values)])
        db.append([(lab("y"), i + 1, v) for i, v in enumerate(values)])
        assert query_instant(db, "sum(x)", 0)[0].points[0][1] == math.fsum(values)
        assert query_instant(db, "sum_over_time(y[1m])", 10)[0].points[0][1] == math.fsum(values)
        naive = 0.0
        for v in values:
            naive += v
        assert naive == 0.5 and math.fsum(values) == 1.5  # plain addition is wrong


def test_nan_and_infinity():
    fs = MemFileSystem()
    with DB.open(fs=fs) as db:
        vals = [1.0, math.nan, 3.0, math.inf, -math.inf]
        db.append([(lab("g"), i, v) for i, v in enumerate(vals)])

        def at(text, t):
            return query_instant(db, text, t)[0].points[0][1]

        assert at("min_over_time(g[1m])", 2) == 1.0  # NaN is skipped
        assert at("max_over_time(g[1m])", 2) == 3.0
        assert math.isnan(at("sum_over_time(g[1m])", 2))
        assert math.isnan(at("quantile_over_time(0.5, g[1m])", 2))
        assert at("max_over_time(g[1m])", 3) == math.inf
        assert math.isnan(at("sum_over_time(g[2ms])", 4))  # inf + -inf
        assert at("sum_over_time(g[1ms])", 3) == math.inf
        assert math.isnan(at("min_over_time(g[1ms])", 1))  # only NaN in the window
        assert at("count_over_time(g[1m])", 4) == 5.0
    with DB.open(fs=MemFileSystem()) as db:
        db.append([(lab("big", i=str(i)), 0, 1.7e308) for i in range(3)])
        assert query_instant(db, "sum(big)", 0)[0].points[0][1] == math.inf


# --- limits -------------------------------------------------------------------------------


def test_step_and_range_limits(qdb):
    with pytest.raises(QueryError, match="step must be more than zero"):
        query_range(qdb, "temp", 0, 10, 0)
    with pytest.raises(QueryError, match="before the start"):
        query_range(qdb, "temp", 10, 0, 1)
    with pytest.raises(QueryError, match=f"limit of {MAX_STEPS}"):
        query_range(qdb, "temp", 0, MAX_STEPS, 1)
    with pytest.raises(QueryError, match="whole milliseconds"):
        query_range(qdb, "temp", 0.5, 10, 1)
    with pytest.raises(QueryError, match="whole milliseconds"):
        query_raw(qdb, "temp", 0, 10.0)
    with pytest.raises(QueryError, match="lookback"):
        query_range(qdb, "temp", 0, 10, 1, lookback=0)
    assert len(query_range(qdb, "temp", 0, MAX_STEPS - 1, 1)[0].points) == MAX_STEPS


def test_query_sees_the_same_data_before_and_after_compaction():
    fs = MemFileSystem()
    options = Options(block_range=1000, max_chunk_samples=7, auto_compact=False)
    with DB.open(fs=fs, options=options) as db:
        for t in range(0, 30_000, 130):
            db.append([(lab("m", k="1"), t, float(t % 17)), (lab("m", k="2"), t, t / 7)])
        queries = [
            "m",
            "avg_over_time(m[1s])",
            "sum(rate(m[2s]))",
            "quantile_over_time(0.9, m[3s])",
        ]
        before = [query_range(db, q, 0, 30_000, 777) for q in queries]
        db.flush()
        middle = [query_range(db, q, 0, 30_000, 777) for q in queries]
        assert db.compact() > 0
        after = [query_range(db, q, 0, 30_000, 777) for q in queries]
        assert before == middle == after
