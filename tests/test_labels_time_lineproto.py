from __future__ import annotations

import pytest

from chronodb.errors import LineProtocolError, QueryError
from chronodb.labels import Matcher, format_labels, labels_match, make_labels
from chronodb.lineproto import MAX_LINE_BYTES, parse_line
from chronodb.timeutil import format_duration, format_time, parse_duration, parse_time

from .conftest import lab

# --- labels -------------------------------------------------------------------


def test_labels_are_sorted_and_empty_values_dropped():
    labels = make_labels({"zone": "eu", "__name__": "cpu", "host": "a", "rack": ""})
    assert labels == (("__name__", "cpu"), ("host", "a"), ("zone", "eu"))
    assert make_labels([("b", "2"), ("a", "1")]) == make_labels({"a": "1", "b": "2"})


@pytest.mark.parametrize(
    ("pairs", "message"),
    [
        ({}, "at least one label"),
        ({"a": ""}, "at least one label"),
        ({"": "x"}, "name is empty"),
        ([("a", "1"), ("a", "2")], "given twice"),
        ({"a": "x\x00y"}, "NUL"),
        ({"a": "v" * 5000}, "limit is 4096"),
        ({"n" * 300: "v"}, "limit is 256"),
        ({f"l{i}": "v" for i in range(65)}, "limit is 64"),
        ({"a": 5}, "must be text"),
        ({"a": "\ud800"}, "not valid Unicode"),
    ],
)
def test_bad_labels(pairs, message):
    with pytest.raises(ValueError, match=message):
        make_labels(pairs)


def test_format_labels():
    assert format_labels(lab("cpu")) == "cpu"
    assert format_labels(lab("cpu", host='a"b')) == 'cpu{host="a\\"b"}'
    assert format_labels(make_labels({"host": "東京 🚀"})) == '{host="東京 🚀"}'


def test_matchers():
    labels = lab("cpu", host="web-1", zone="eu-1")
    assert labels_match(labels, [Matcher("host", "=", "web-1")])
    assert not labels_match(labels, [Matcher("host", "!=", "web-1")])
    assert labels_match(labels, [Matcher("host", "=~", "web-.*"), Matcher("zone", "!~", "us-.*")])
    # Regular expressions must match the whole value, not a part of it.
    assert not labels_match(labels, [Matcher("host", "=~", "web")])
    # A label that is not there is the empty string.
    assert labels_match(labels, [Matcher("rack", "=", "")])
    assert not labels_match(labels, [Matcher("rack", "!=", "")])
    assert labels_match(labels, [Matcher("rack", "=~", ".*")])
    assert labels_match(labels, [])


def test_bad_matchers():
    with pytest.raises(QueryError, match="bad regular expression"):
        Matcher("a", "=~", "(")
    with pytest.raises(QueryError, match="limit is 256"):
        Matcher("a", "=~", "x" * 300)
    with pytest.raises(QueryError, match="unknown matcher"):
        Matcher("a", "==", "x")


# --- time -----------------------------------------------------------------------


@pytest.mark.parametrize(
    ("text", "ms"),
    [("250ms", 250), ("30s", 30_000), ("5m", 300_000), ("1h30m", 5_400_000), ("7d", 604_800_000),
     ("1w", 604_800_000), ("1y", 31_536_000_000), ("1h1ms", 3_600_001)],
)  # fmt: skip
def test_durations(text, ms):
    assert parse_duration(text) == ms
    assert parse_duration(format_duration(ms)) == ms


@pytest.mark.parametrize("text", ["", "5", "m", "5x", "0s", "-5m", "5m1h", "1m1m", "1.5h", "5 m",
                                  "9" * 30 + "y"])  # fmt: skip
def test_bad_durations(text):
    with pytest.raises(ValueError, match="bad duration"):
        parse_duration(text)


def test_times():
    assert parse_time("0") == 0
    assert parse_time("-1500") == -1500
    assert parse_time("2014-07-01T00:00:00Z") == 1_404_172_800_000
    assert parse_time("2014-07-01T00:00:00") == 1_404_172_800_000
    assert parse_time("2014-07-01T02:00:00+02:00") == 1_404_172_800_000
    assert parse_time("2014-07-01T00:00:00.250Z") == 1_404_172_800_250
    assert parse_time("1969-12-31T23:59:59Z") == -1000
    assert format_time(1_404_172_800_000) == "2014-07-01T00:00:00Z"
    assert format_time(1_404_172_800_250) == "2014-07-01T00:00:00.250Z"
    assert format_time(-1000) in ("1969-12-31T23:59:59Z", "-1000")  # Windows has no negative
    assert format_time(10**30) == str(10**30)
    for bad in ["", "yesterday", "2014-13-01", "1e3", "9" * 40]:
        with pytest.raises(ValueError, match="bad time"):
            parse_time(bad)


# --- line protocol -----------------------------------------------------------------


def test_one_line_many_fields():
    out = parse_line("cpu,host=a,zone=eu usage=1.5,idle=2i,up=t,value=7 1465839830100400200")
    assert out == [
        (lab("cpu_usage", host="a", zone="eu"), 1465839830100, 1.5),
        (lab("cpu_idle", host="a", zone="eu"), 1465839830100, 2.0),
        (lab("cpu_up", host="a", zone="eu"), 1465839830100, 1.0),
        (lab("cpu", host="a", zone="eu"), 1465839830100, 7.0),
    ]


@pytest.mark.parametrize(("precision", "ms"), [("ns", 1), ("us", 1500), ("ms", 1_500_000),
                                               ("s", 1_500_000_000)])  # fmt: skip
def test_precision(precision, ms):
    assert parse_line("m value=1 1500000", precision)[0][1] == ms


def test_negative_timestamps_round_down():
    assert parse_line("m value=1 -1", "ns")[0][1] == -1
    assert parse_line("m value=1 -1500", "us")[0][1] == -2


def test_blank_lines_comments_and_crlf():
    assert parse_line("") == []
    assert parse_line("   \r\n") == []
    assert parse_line("# a comment") == []
    assert parse_line("m value=1 5\r\n", "ms") == [(lab("m"), 5, 1.0)]
    assert parse_line("  m value=1   5  ", "ms") == [(lab("m"), 5, 1.0)]


def test_escapes():
    out = parse_line(r"my\ cpu\,x,ho\=st=a\ b\,c,p=C:\\dir fie\ ld=2 5", "ms")
    assert out == [
        (make_labels({"__name__": "my cpu,x_fie ld", "ho=st": "a b,c", "p": "C:\\dir"}), 5, 2.0)
    ]


def test_unicode_and_emoji():
    out = parse_line("température,ville=Zürich,note=🚀 value=21.5 5", "ms")
    assert out == [
        (make_labels({"__name__": "température", "ville": "Zürich", "note": "🚀"}), 5, 21.5)
    ]


def test_numbers():
    def value(raw):
        return parse_line(f"m value={raw} 5", "ms")[0][2]

    assert value("-1.234456e+78") == -1.234456e78
    assert value(".5") == 0.5
    assert value("9223372036854775807i") == float(2**63 - 1)
    assert value("18446744073709551615u") == float(2**64 - 1)
    assert value("-3i") == -3.0
    for true in ["t", "T", "true", "True", "TRUE"]:
        assert value(true) == 1.0
    for false in ["f", "F", "false", "False", "FALSE"]:
        assert value(false) == 0.0


def test_missing_timestamp():
    with pytest.raises(LineProtocolError, match="no timestamp"):
        parse_line("m value=1")
    assert parse_line("m value=1", default_time=77) == [(lab("m"), 77, 1.0)]


@pytest.mark.parametrize(
    ("line", "message"),
    [
        ("justone", "expected 'measurement"),
        ("m value=1 5 extra", "too many"),
        (",host=a value=1 5", "measurement name is empty"),
        ("m,host value=1 5", "bad tag"),
        ("m,host= value=1 5", "bad tag"),
        ("m,__name__=x value=1 5", "reserved"),
        ("m,a=1,a=2 value=1 5", "given twice"),
        ("m value 5", "bad field"),
        ("m value= 5", "no value"),
        ("m =1 5", "bad field"),
        ("m value=abc 5", "bad value"),
        ("m value=nan 5", "bad value"),
        ("m value=inf 5", "bad value"),
        ("m value=1e999 5", "bad value"),
        ("m value=1_000 5", "bad value"),
        ("m value=-1u 5", "bad value"),
        ("m value=99999999999999999999i 5", "bad value"),
        ('m value="text" 5', "is a string"),
        ('m value="two words" 5', "is a string"),
        ("m value=1,value=2 5", "given twice"),
        ("m value=1 12.5", "bad timestamp"),
        ("m value=1 99999999999999999999", "does not fit"),
        ("m value=1\x00 5", "NUL"),
        ("m value=1 " + "5" * MAX_LINE_BYTES, "limit is"),
    ],
)
def test_bad_lines(line, message):
    with pytest.raises(LineProtocolError, match=message):
        parse_line(line, "ms")


def test_seconds_overflow_is_refused():
    with pytest.raises(LineProtocolError, match="does not fit"):
        parse_line("m value=1 9223372036854775807", "s")


def test_unknown_precision():
    with pytest.raises(ValueError, match="unknown precision"):
        parse_line("m value=1 5", "hours")
