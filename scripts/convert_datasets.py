#!/usr/bin/env python3
"""Turn the downloaded datasets into line-protocol files for chronodb.

    python scripts/convert_datasets.py DATA_DIR OUT_DIR

Writes, with timestamps in whole seconds (use ``--precision s``):

    nab_taxi.lp      NYC taxi passengers per 30 minutes, 1 series
    nab_real.lp      all 47 "real" NAB series, lines sorted by time
    nab_aws.lp       the 17 AWS CloudWatch series only (server metrics)
    uci_power.lp     household power, 7 series, one sample a minute
    noaa_lga.lp      LaGuardia weather observations 2023, 4 series

The dataset timestamps carry no time zone; they are read as UTC. That
shifts the clock labels but not the spacing, which is all compression sees.
Rows with missing measurements are skipped, as the sources mark them.
"""

from __future__ import annotations

import csv
import sys
from datetime import UTC, datetime
from pathlib import Path


def seconds(text: str, fmt: str) -> int:
    return int(datetime.strptime(text, fmt).replace(tzinfo=UTC).timestamp())


def number(text: str) -> str:
    """Normalise a decimal so the line parser reads the same float."""
    return repr(float(text))


def nab(data: Path, out: Path) -> None:
    rows: list[tuple[int, str, str]] = []  # time, series tag, value
    for path in sorted((data / "nab").glob("*/*.csv")):
        category = path.parent.name
        name = path.stem
        last = None
        with path.open(encoding="utf-8", newline="") as f:
            reader = csv.reader(f)
            next(reader)
            for stamp, value in reader:
                t = seconds(stamp[:19], "%Y-%m-%d %H:%M:%S")
                if last is not None and t <= last:
                    continue  # a few files repeat or reorder a timestamp
                last = t
                rows.append((t, f"nab,category={category},series={name}", number(value)))
    rows.sort(key=lambda r: (r[0], r[1]))
    with (out / "nab_real.lp").open("w", encoding="utf-8", newline="\n") as f:
        for t, tag, value in rows:
            f.write(f"{tag} value={value} {t}\n")
    with (out / "nab_aws.lp").open("w", encoding="utf-8", newline="\n") as f:
        for t, tag, value in rows:
            if "category=realAWSCloudwatch" in tag:
                f.write(f"{tag} value={value} {t}\n")
    with (out / "nab_taxi.lp").open("w", encoding="utf-8", newline="\n") as f:
        for t, tag, value in rows:
            if tag.endswith("series=nyc_taxi"):
                f.write(f"nyc_taxi value={value} {t}\n")


def uci(data: Path, out: Path) -> None:
    fields = ["active_kw", "reactive_kw", "voltage", "current_a", "sub1_wh", "sub2_wh", "sub3_wh"]
    src = data / "uci" / "household_power_consumption.txt"
    with (
        src.open(encoding="ascii", newline="") as f,
        (out / "uci_power.lp").open("w", encoding="utf-8", newline="\n") as w,
    ):
        next(f)
        for line in f:
            parts = line.rstrip("\r\n").split(";")
            if "?" in parts or len(parts) != 9:
                continue  # the dataset marks missing measurements with "?"
            t = seconds(parts[0] + " " + parts[1], "%d/%m/%Y %H:%M:%S")
            body = ",".join(f"{k}={number(v)}" for k, v in zip(fields, parts[2:], strict=True))
            w.write(f"power,site=sceaux {body} {t}\n")


def noaa(data: Path, out: Path) -> None:
    src = data / "noaa" / "72503014732-2023.csv"
    seen: set[int] = set()
    rows = []
    with src.open(encoding="utf-8", newline="") as f:
        for row in csv.DictReader(f):
            t = seconds(row["DATE"], "%Y-%m-%dT%H:%M:%S")
            if t in seen:
                continue
            fields = []
            # ISD encodes each reading as a scaled integer plus a quality code.
            temp = row["TMP"].split(",")[0]
            if temp and temp != "+9999":
                fields.append(f"temp_c={int(temp) / 10!r}")
            dew = row["DEW"].split(",")[0]
            if dew and dew != "+9999":
                fields.append(f"dewpoint_c={int(dew) / 10!r}")
            pressure = row["SLP"].split(",")[0]
            if pressure and pressure != "99999":
                fields.append(f"pressure_hpa={int(pressure) / 10!r}")
            wind = row["WND"].split(",")
            if len(wind) >= 4 and wind[3] != "9999":
                fields.append(f"wind_mps={int(wind[3]) / 10!r}")
            if fields:
                seen.add(t)
                rows.append((t, ",".join(fields)))
    rows.sort()
    with (out / "noaa_lga.lp").open("w", encoding="utf-8", newline="\n") as w:
        for t, body in rows:
            w.write(f"weather,station=KLGA {body} {t}\n")


def main(argv: list[str]) -> int:
    if len(argv) != 3:
        print("usage: convert_datasets.py DATA_DIR OUT_DIR", file=sys.stderr)
        return 2
    data, out = Path(argv[1]), Path(argv[2])
    out.mkdir(parents=True, exist_ok=True)
    nab(data, out)
    uci(data, out)
    noaa(data, out)
    for path in sorted(out.glob("*.lp")):
        with path.open("rb") as f:
            lines = sum(1 for _ in f)
        print(f"{path.name:16} {lines:>10,} lines  {path.stat().st_size:>12,} bytes")
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv))
