from __future__ import annotations

import pytest

from chronodb import faults
from chronodb import gorilla as g
from chronodb.lineproto import parse_line
from chronodb.measure import measure_series, new_totals, summarize

from .conftest import FIXTURES


def load(name):
    series = {}
    for line in (FIXTURES / name).read_text(encoding="utf-8").splitlines():
        for labels, t, v in parse_line(line, "s"):
            entry = series.setdefault(labels, ([], []))
            entry[0].append(t // 1000)
            entry[1].append(v)
    return series


def test_real_household_power_data():
    totals = new_totals()
    for ts, vs in load("uci_power_400.lp").values():
        measure_series(ts, vs, 120, totals)
    result = summarize(totals)
    assert result["samples"] == 2800 and result["chunks"] == 7 * 4
    # One reading a minute, on the minute: nearly every timestamp is one bit.
    assert result["timestamp_bits_per_sample"] < 1.2
    assert result["bytes"] == totals[g.ST_BYTES]
    assert result["bytes_per_sample"] == pytest.approx(result["bytes"] / 2800)
    assert result["compression_ratio"] == pytest.approx(16 / result["bytes_per_sample"])
    per_sample = (
        result["timestamp_bits_per_sample"]
        + result["value_bits_per_sample"]
        + result["header_bits_per_sample"]
    )
    # The three parts account for every byte (up to padding at chunk ends).
    assert 0 <= result["bytes_per_sample"] * 8 - per_sample < 8 * 28 / 2800
    assert sum(result["timestamps_pct"].values()) == pytest.approx(100, abs=0.05)


def test_real_weather_data_is_irregular():
    totals = new_totals()
    for ts, vs in load("noaa_lga_300.lp").values():
        measure_series(ts, vs, 120, totals)
    result = summarize(totals)
    assert result["timestamps_pct"]["1 bit (on schedule)"] < 60
    assert result["timestamp_bits_per_sample"] > 8


def test_measure_checks_the_round_trip():
    ts = [0, 100, 136, 172]
    with faults.planted("dod-boundary"), pytest.raises(AssertionError, match="round trip"):
        measure_series(ts, [1.0] * 4, 120, new_totals())
    measure_series(ts, [1.0] * 4, 120, new_totals())


def test_empty():
    assert summarize(new_totals()) == {"samples": 0}
    measure_series([], [], 120, new_totals())
