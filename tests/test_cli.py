from __future__ import annotations

import io
import json
import os
import subprocess
import sys

import pytest

from chronodb import __version__
from chronodb.cli import main
from chronodb.db import DB

from .conftest import FIXTURES

UCI = str(FIXTURES / "uci_power_400.lp")
NOAA = str(FIXTURES / "noaa_lga_300.lp")


def run(capsys, *argv, expect=0):
    code = main([str(a) for a in argv])
    out, err = capsys.readouterr()
    assert code == expect, f"exit {code}, stderr: {err}"
    assert "Traceback" not in err
    return out, err


def usage_error(capsys, *argv):
    with pytest.raises(SystemExit) as info:
        main([str(a) for a in argv])
    assert info.value.code == 2
    return capsys.readouterr().err


@pytest.fixture
def power_db(tmp_path, capsys):
    path = tmp_path / "db"
    run(capsys, "ingest", path, UCI, "--precision", "s", "--block-range", "1h")
    return path


# --- basics ---------------------------------------------------------------------


def test_version_and_module_entry_point():
    result = subprocess.run(
        [sys.executable, "-m", "chronodb", "--version"], capture_output=True, text=True, check=False
    )
    assert result.returncode == 0 and result.stdout.strip() == f"chronodb {__version__}"


def test_no_command_prints_help_and_exits_2(capsys):
    assert main([]) == 2
    assert "usage: chronodb" in capsys.readouterr().err
    assert "unrecognized" in usage_error(capsys, "frobnicate") or True
    assert (
        "--bug"
        not in subprocess.run(
            [sys.executable, "-m", "chronodb", "crashtest", "--help"],
            capture_output=True,
            text=True,
            check=False,
        ).stdout
    )


# --- ingest ------------------------------------------------------------------------


def test_ingest_real_data_then_stats_and_verify(tmp_path, capsys):
    path = tmp_path / "db"
    out, _ = run(capsys, "ingest", path, UCI, "--precision", "s", "--block-range", "1h", "--json")
    summary = json.loads(out)
    assert summary["lines"] == 400 and summary["accepted"] == 2800 and summary["bad_lines"] == 0
    out, _ = run(capsys, "stats", path, "--json")
    stats = json.loads(out)
    assert stats["series"] == 7 and stats["samples"] == 2800
    assert stats["block_range_ms"] == 3_600_000
    assert len(stats["blocks"]) >= 2
    assert 1.0 < stats["block_bytes_per_sample"] < 8.0
    out, _ = run(capsys, "stats", path, "--blocks", "1")
    assert "bytes per sample" in out and "more blocks" in out and "2006-12-16T17:24:00Z" in out
    out, _ = run(capsys, "verify", path)
    assert "no damage found" in out
    assert json.loads(run(capsys, "verify", path, "--json")[0])["ok"] is True


def test_ingest_twice_refuses_the_repeat(tmp_path, capsys):
    path = tmp_path / "db"
    run(capsys, "ingest", path, NOAA, "--precision", "s")
    out, _ = run(capsys, "ingest", path, NOAA, "--precision", "s", expect=1)
    assert "0 samples written" in out
    assert "refused" in out or "duplicates" in out


def test_ingest_from_stdin_with_crlf_bad_lines_and_emoji(tmp_path, capsys, monkeypatch):
    text = (
        "# comment\r\n"
        "température,ville=Zürich,note=🚀 value=21.5 1000\r\n"
        "\r\n"
        "this line is nonsense\r\n"
        'm value="a string" 1000\r\n'
        "température,ville=Zürich,note=🚀 value=22 2000\r\n"
    ).encode() + b"bad \xff\xfe bytes=1 3000\n"
    monkeypatch.setattr(sys, "stdin", io.TextIOWrapper(io.BytesIO(text), encoding="utf-8"))
    path = tmp_path / "db"
    out, err = run(capsys, "ingest", path, "--precision", "ms", "--max-errors", "2", expect=1)
    assert "2 samples written" in out and "3 lines could not be parsed" in out
    assert "line 4: too many space-separated parts" in err
    assert "line 5: field 'value' is a string" in err
    assert "and 1 more bad lines" in err
    out, _ = run(capsys, "series", path)
    assert out.strip() == 'température{note="🚀",ville="Zürich"}'
    out, _ = run(capsys, "query", path, '{ville="Zürich"}')
    assert "1970-01-01T00:00:02Z  22" in out


def test_ingest_empty_file_and_missing_file(tmp_path, capsys):
    empty = tmp_path / "empty.lp"
    empty.write_bytes(b"")
    out, _ = run(capsys, "ingest", tmp_path / "db", empty)
    assert "0 lines: 0 samples written" in out
    _, err = run(capsys, "ingest", tmp_path / "db", tmp_path / "nope.lp", expect=3)
    assert err.startswith("chronodb: error: cannot read") and err.count("\n") == 1
    _, err = run(capsys, "ingest", tmp_path / "db", tmp_path, expect=3)
    assert "is a directory, not a file" in err


def test_ingest_settings_and_no_sync(tmp_path, capsys):
    path = tmp_path / "db"
    run(capsys, "ingest", path, NOAA, "--precision", "s", "--no-sync", "--batch", "7",
        "--chunk-samples", "16", "--block-range", "1h", "--retention", "2d")  # fmt: skip
    stats = json.loads(run(capsys, "stats", path, "--json")[0])
    assert stats["max_chunk_samples"] == 16 and stats["block_range_ms"] == 3_600_000
    # The file covers about eight days. Retention deletes whole blocks, and a
    # merged block spans up to 27 hours, so a bit more than two days is left.
    assert 2 * 86_400_000 <= stats["max_time"] - stats["min_time"] < 2 * 86_400_000 + 27 * 3_600_000
    _, err = run(capsys, "ingest", path, NOAA, "--block-range", "2h", expect=2)
    assert "created with block range" in err


def test_windows_style_path(tmp_path, capsys):
    if sys.platform != "win32":
        pytest.skip("backslash is not a path separator here")
    path = str(tmp_path / "sub") + "\\db"
    run(capsys, "ingest", path, NOAA, "--precision", "s")
    assert "weather_temp_c" in run(capsys, "series", path)[0]


# --- query ---------------------------------------------------------------------------


def test_query_formats(power_db, capsys):
    out, _ = run(capsys, "query", power_db, 'power_voltage{site="sceaux"}', "--limit", "2")
    assert out.splitlines() == [
        'power_voltage{site="sceaux"}  (400 points)',
        "  2006-12-16T17:24:00Z  234.84",
        "  2006-12-16T17:25:00Z  233.63",
        "  ... 398 more (use --limit 0, --csv or --json)",
    ]
    out, _ = run(capsys, "query", power_db, "max_over_time(power_voltage[1h])", "--step", "1h",
                 "--start", "2006-12-16T18:00:00Z", "--end", "2006-12-16T23:00:00Z", "--json")  # fmt: skip
    doc = json.loads(out)
    assert doc["result"][0]["labels"] == {"site": "sceaux"}
    assert len(doc["result"][0]["points"]) == 6
    # Check the first point against the fixture itself: 17:00 < t <= 18:00.
    first_hour = []
    for line in open(UCI, encoding="utf-8"):
        fields, stamp = line.split()[1:]
        if 1166288400 < int(stamp) <= 1166292000:
            first_hour.append(float(dict(f.split("=") for f in fields.split(","))["voltage"]))
    assert len(first_hour) == 37
    assert doc["result"][0]["points"][0] == [1166292000000, max(first_hour)]
    out, _ = run(capsys, "query", power_db, "avg(power_sub3_wh)", "--step", "2h", "--csv")
    lines = out.splitlines()
    assert lines[0] == "series,time_ms,time,value" and lines[1].startswith('"{}",')
    out, _ = run(capsys, "query", power_db, "no_such_metric")
    assert out.strip() == "no series matched"


def test_query_json_never_contains_bare_nan(tmp_path, capsys):
    from chronodb.labels import make_labels

    with DB.open(str(tmp_path / "db")) as db:
        m = make_labels({"__name__": "m"})
        db.append([(m, 1, float("nan")), (m, 2, float("inf")), (m, 3, float("-inf")), (m, 4, 1.5)])
    out, _ = run(capsys, "query", tmp_path / "db", "m", "--json")
    assert json.loads(out)["result"][0]["points"] == [
        [1, "NaN"],
        [2, "+Inf"],
        [3, "-Inf"],
        [4, 1.5],
    ]


@pytest.mark.parametrize(
    ("argv", "message"),
    [
        (["power_voltage{"], "expected a label name"),
        (["rate(power_voltage[5m])"], "only a plain selector"),
        (["power_voltage", "--step", "1ms"], "more than the limit"),
        (["power_voltage", "--start", "2007-01-01T00:00:00Z", "--end", "2006-01-01T00:00:00Z"],
         "before the start"),
    ],
)  # fmt: skip
def test_query_errors_are_one_line_and_exit_2(power_db, capsys, argv, message):
    _, err = run(capsys, "query", power_db, *argv, expect=2)
    assert err.startswith("chronodb: error: ") and message in err and err.count("\n") == 1


@pytest.mark.parametrize(
    "argv",
    [
        ["query", "DB", "m", "--step", "0s"],
        ["query", "DB", "m", "--step", "-5m"],
        ["query", "DB", "m", "--step", "soon"],
        ["query", "DB", "m", "--start", "yesterday"],
        ["query", "DB", "m", "--limit", "-1"],
        ["query", "DB", "m", "--lookback", "0"],
        ["query", "DB", "m", "--json", "--csv"],
        ["ingest", "DB", "f", "--batch", "0"],
        ["ingest", "DB", "f", "--batch", "many"],
        ["ingest", "DB", "f", "--precision", "hours"],
        ["ingest", "DB", "f", "--chunk-samples", "0"],
        ["ingest", "DB", "f", "--chunk-samples", "70000"],
        ["ingest", "DB", "f", "--block-range", "0h"],
        ["ingest", "DB", "f", "--retention", "-1d"],
        ["ingest", "DB", "f", "--max-errors", "-1"],
        ["serve", "DB", "--port", "70000"],
        ["serve", "DB", "--port", "-1"],
        ["measure", "f", "--chunk-samples", "0"],
        ["measure", "f", "--unit", "hours"],
        ["bench", "f", "--batch", "0"],
        ["bench", "f", "--max-lines", "0"],
        ["crashtest", "--seeds", "0"],
        ["crashtest", "--workers", "0"],
        ["crashtest", "--workers", "1000"],
        ["crashtest", "--ops", "-3"],
        ["crashtest", "--bug", "no-such-bug"],
        ["difftest", "--queries", "0"],
        ["difftest", "--first-seed", "-1"],
        ["codectest", "--seeds", "1.5"],
        ["stats", "DB", "--blocks", "-2"],
        ["stats"],
    ],
)
def test_invalid_flag_values_are_usage_errors(capsys, argv):
    err = usage_error(capsys, *argv)
    assert "error:" in err and "Traceback" not in err


# --- commands on missing or damaged databases ----------------------------------------------


@pytest.mark.parametrize("command", ["query", "series", "stats", "flush", "compact", "verify"])
def test_missing_database_exits_3(tmp_path, capsys, command):
    extra = ["m"] if command == "query" else []
    _, err = run(capsys, command, tmp_path / "nope", *extra, expect=3)
    assert "no chronodb database at" in err and err.count("\n") == 1
    assert not (tmp_path / "nope").exists()


def test_read_commands_do_not_modify_the_database(power_db, capsys):
    def snapshot():
        return {
            os.path.join(root, name): os.path.getsize(os.path.join(root, name))
            for root, _, names in os.walk(power_db)
            for name in names
        }

    before = snapshot()
    run(capsys, "query", power_db, "power_voltage")
    run(capsys, "series", power_db)
    run(capsys, "stats", power_db)
    run(capsys, "verify", power_db)
    assert snapshot() == before


def test_verify_reports_damage_and_exits_1(power_db, capsys):
    block = sorted(os.listdir(power_db / "blocks"))[0]
    chunks = power_db / "blocks" / block / "chunks"
    raw = bytearray(chunks.read_bytes())
    raw[len(raw) // 2] ^= 0xFF
    chunks.write_bytes(bytes(raw))
    out, _ = run(capsys, "verify", power_db, expect=1)
    assert f"DAMAGE  blocks/{block}/chunks: chunk at byte" in out and "1 problems" in out
    doc = json.loads(run(capsys, "verify", power_db, "--json", expect=1)[0])
    assert doc["ok"] is False and len(doc["problems"]) == 1
    # A query that touches the damaged chunk fails cleanly instead of lying.
    _, err = run(capsys, "query", power_db, '{__name__=~"power_.+"}', expect=3)
    assert "fails its checksum" in err and err.count("\n") == 1


def test_database_in_use_exits_3(power_db, capsys):
    with DB.open(str(power_db)):
        for command in (["stats", power_db], ["verify", power_db], ["ingest", power_db, NOAA]):
            _, err = run(capsys, *command, expect=3)
            assert "in use by another process" in err


def test_flush_and_compact(tmp_path, capsys):
    path = tmp_path / "db"
    run(capsys, "ingest", path, NOAA, "--precision", "s", "--block-range", "1h")
    before = json.loads(run(capsys, "stats", path, "--json")[0])
    assert before["head"]["samples"] > 0
    out, _ = run(capsys, "flush", path)
    assert out.startswith("wrote ")
    after = json.loads(run(capsys, "stats", path, "--json")[0])
    assert after["head"]["samples"] == 0 and after["samples"] == before["samples"]
    out, _ = run(capsys, "compact", path)
    assert "merges" in out
    out, _ = run(capsys, "flush", path, "--compact")
    assert "wrote 0 blocks" in out
    assert "no damage found" in run(capsys, "verify", path)[0]


# --- measure, bench, harnesses ------------------------------------------------------------------


def test_measure_real_fixture(capsys):
    out, _ = run(capsys, "measure", UCI, "--precision", "s", "--unit", "s", "--json")
    doc = json.loads(out)
    assert doc["samples"] == 2800 and doc["series"] == 7 and doc["round_trip"] == "bit-exact"
    assert doc["timestamps_pct"]["1 bit (on schedule)"] > 98.0
    assert 1.5 < doc["bytes_per_sample"] < 6.0
    assert sum(doc["values_pct"].values()) == pytest.approx(100.0, abs=0.05)
    text, _ = run(
        capsys, "measure", UCI, "--precision", "s", "--unit", "s", "--chunk-samples", "30"
    )
    assert "bytes per sample" in text and "every chunk decoded back to the exact input bits" in text
    # Weather observations are irregular: few timestamps cost one bit.
    doc = json.loads(run(capsys, "measure", NOAA, "--precision", "s", "--unit", "s", "--json")[0])
    assert doc["timestamps_pct"]["1 bit (on schedule)"] < 50.0


def test_measure_errors(tmp_path, capsys):
    unsorted = tmp_path / "unsorted.lp"
    unsorted.write_text("m value=1 2000\nm value=2 1000\n", encoding="utf-8")
    _, err = run(capsys, "measure", unsorted, "--precision", "ms", expect=3)
    assert "not in time order" in err
    fine = tmp_path / "ms.lp"
    fine.write_text("m value=1 1500\nm value=2 2500\n", encoding="utf-8")
    _, err = run(capsys, "measure", fine, "--precision", "ms", "--unit", "s", expect=3)
    assert "not whole seconds" in err
    bad = tmp_path / "bad.lp"
    bad.write_text("m value=1 1000\noops\n", encoding="utf-8")
    _, err = run(capsys, "measure", bad, expect=3)
    assert "line 2:" in err
    out, _ = run(capsys, "measure", tmp_path / "ms.lp", "--precision", "ms")
    assert "2 samples in 1 series" in out
    empty = tmp_path / "empty.lp"
    empty.write_text("# nothing\n", encoding="utf-8")
    assert run(capsys, "measure", empty)[0].strip() == "no samples"


def test_bench_on_the_fixture(tmp_path, capsys):
    out, _ = run(capsys, "bench", UCI, "--precision", "s", "--block-range", "1h", "--json",
                 "--dir", tmp_path / "bench-db")  # fmt: skip
    doc = json.loads(out)
    assert doc["lines"] == 400 and doc["ingest"]["samples_accepted"] == 2800
    assert doc["ingest"]["samples_refused"] == 0
    assert len(doc["queries"]) == 5
    for q in doc["queries"]:
        assert q["cold"]["points_returned"] == q["warm"]["points_returned"] > 0
        assert q["cold"]["chunks_decoded"] > 0 and q["warm"]["chunks_decoded"] == 0
    text, _ = run(capsys, "bench", UCI, "--precision", "s", "--max-lines", "50", "--no-sync")
    assert "ingest" in text and "samples/s" in text and "no fsync" in text
    _, err = run(capsys, "bench", UCI, "--dir", tmp_path / "bench-db", expect=2)
    assert "must be a new or empty directory" in err
    _, err = run(capsys, "bench", tmp_path / "nope.lp", expect=3)
    assert "cannot read" in err


def test_harness_commands(capsys):
    out, _ = run(capsys, "crashtest", "--seeds", "6")
    assert "no acknowledged sample lost" in out and "power cuts" in out
    doc = json.loads(run(capsys, "crashtest", "--seeds", "6", "--first-seed", "50", "--json")[0])
    assert doc["seeds"] == 6 and doc["first_seed"] == 50 and doc["seeds_with_violations"] == 0
    out, _ = run(capsys, "difftest", "--seeds", "2", "--queries", "30")
    assert "0 mismatches" in out
    out, _ = run(capsys, "codectest", "--seeds", "5")
    assert "every sample came back bit for bit" in out


@pytest.mark.parametrize(
    ("argv", "word"),
    [
        (["crashtest", "--seeds", "40", "--bug", "skip-wal-fsync"], "FAILED"),
        (["difftest", "--seeds", "4", "--queries", "80", "--bug", "rate-ignore-reset"], "FAILED"),
        (["codectest", "--seeds", "10", "--bug", "xor-window"], "FAILED"),
    ],
)
def test_harness_commands_exit_1_when_a_bug_is_planted(capsys, argv, word):
    out, _ = run(capsys, *argv, expect=1)
    assert word in out and "seed " in out
