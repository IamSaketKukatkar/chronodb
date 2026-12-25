#!/usr/bin/env bash
# Regenerate every number in the README into docs/results/.
#
#   bash scripts/reproduce.sh DATA_DIR [WORKERS]
#
# DATA_DIR is a scratch directory for the downloaded datasets (about 150 MB)
# and the line-protocol files made from them (about 300 MB). Takes roughly
# 15 minutes on a laptop. Run from the repository root with the project's
# virtual environment active (or CHRONODB=.venv/bin/chronodb).
set -euo pipefail

DATA="${1:?usage: reproduce.sh DATA_DIR [WORKERS]}"
WORKERS="${2:-4}"
CHRONODB="${CHRONODB:-chronodb}"
PYTHON="${PYTHON:-python3}"
OUT=docs/results
mkdir -p "$OUT" "$DATA"

echo "== machine"
{
  date -u +"%Y-%m-%dT%H:%M:%SZ"
  uname -srm
  "$PYTHON" --version
  uptime
  if command -v sysctl >/dev/null; then sysctl -n machdep.cpu.brand_string hw.ncpu hw.memsize 2>/dev/null || true; fi
  if command -v pmset >/dev/null; then pmset -g batt | head -2; pmset -g | grep -E "lowpowermode|powermode" || true; fi
} > "$OUT/machine.txt"

echo "== datasets"
"$PYTHON" -I scripts/fetch_datasets.py "$DATA/raw" > "$OUT/datasets.txt"
"$PYTHON" -I scripts/convert_datasets.py "$DATA/raw" "$DATA/lp" > "$OUT/converted.txt"

echo "== compression"
for name in nab_taxi nab_aws nab_real noaa_lga uci_power; do
  "$CHRONODB" measure "$DATA/lp/$name.lp" --precision s --unit s > "$OUT/measure-$name.txt"
  "$CHRONODB" measure "$DATA/lp/$name.lp" --precision s --unit s --json > "$OUT/measure-$name.json"
done
{
  for name in nab_taxi nab_aws nab_real noaa_lga; do
    for chunk in 15 30 60 120 240 480 2000 10000; do
      printf "%-10s %6s  " "$name" "$chunk"
      "$CHRONODB" measure "$DATA/lp/$name.lp" --precision s --unit s --chunk-samples "$chunk" | sed -n 2p
    done
  done
} > "$OUT/measure-chunk-size.txt"
{
  for name in nab_taxi nab_aws nab_real noaa_lga; do
    printf "%-10s ms  " "$name"
    "$CHRONODB" measure "$DATA/lp/$name.lp" --precision s --unit ms | sed -n 2p
  done
} > "$OUT/measure-milliseconds.txt"

echo "== whole database on disk"
{
  for name in nab_real noaa_lga; do
    rm -rf "$DATA/db-$name"
    echo "--- $name"
    "$CHRONODB" ingest "$DATA/db-$name" "$DATA/lp/$name.lp" --precision s --block-range 1d
    "$CHRONODB" flush "$DATA/db-$name"
    "$CHRONODB" stats "$DATA/db-$name" --blocks 0
    "$CHRONODB" verify "$DATA/db-$name"
  done
} | sed "s|$DATA|DATA|g" > "$OUT/database-size.txt"

echo "== harnesses"
"$CHRONODB" codectest --seeds 5000 --json > "$OUT/codectest-none.json"
"$CHRONODB" crashtest --seeds 20000 --workers "$WORKERS" --json > "$OUT/crashtest-none.json"
"$CHRONODB" difftest --seeds 1000 --queries 300 --workers "$WORKERS" --json > "$OUT/difftest-none.json"
for bug in dod-boundary xor-window skip-wal-fsync early-wal-truncate compact-drop-last \
           window-closed-left rate-ignore-reset stale-lookback; do
  "$CHRONODB" codectest --seeds 1000 --bug "$bug" --json > "$OUT/codectest-$bug.json" || true
  "$CHRONODB" crashtest --seeds 2000 --workers "$WORKERS" --bug "$bug" --json > "$OUT/crashtest-$bug.json" || true
  "$CHRONODB" difftest --seeds 200 --queries 300 --workers "$WORKERS" --bug "$bug" --json > "$OUT/difftest-$bug.json" || true
done

echo "== throughput"
{ uptime; if command -v pmset >/dev/null; then pmset -g | grep -E "lowpowermode|powermode" || true; fi; } > "$OUT/bench-load.txt"
rm -rf "$DATA/bench-db"
"$CHRONODB" bench "$DATA/lp/uci_power.lp" --precision s --block-range 1d --dir "$DATA/bench-db" --json > "$OUT/bench-uci.json"
uptime >> "$OUT/bench-load.txt"
echo "done: see $OUT"
