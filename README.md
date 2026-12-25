# chronodb

**A time-series database, written from scratch, that was unplugged 70,248
times in testing and never lost one of 24 million acknowledged samples.**

chronodb stores numbered measurements over time ("CPU of host a was 41.5% at
12:00:05") the way Facebook's Gorilla and Prometheus do: timestamps and
floats squeezed with the Gorilla bit-level codec, recent data in memory
behind a write-ahead log, older data in immutable blocks with a label index,
compaction, retention, and a small PromQL-like query language. About 6,000
lines of Python with **no runtime dependencies** (standard library only),
plus 3,200 lines of tests.

[![CI](https://github.com/IamSaketKukatkar/chronodb/actions/workflows/ci.yml/badge.svg)](https://github.com/IamSaketKukatkar/chronodb/actions/workflows/ci.yml)

## Why this exists

Writing a storage engine is not the hard part. Knowing that it is correct
is. Three things can go wrong quietly:

* the **codec** can return a number that is almost, but not exactly, what
  was stored;
* a **crash** at the wrong moment can lose data the database had already
  said was saved;
* a **query** can be off by one sample at a window edge and still look
  plausible.

None of these show up when you run the program and look at the output. So
the engine is half of this project and the checking is the other half:

1. **Codec**: random and nasty chunks (NaN payloads, infinities, -0.0,
   timestamps at every bucket edge) must come back bit for bit.
2. **Crashes**: the engine runs on a simulated disk that can lose power at
   any file operation. After each cut the database is reopened and compared
   with a plain record of what was acknowledged.
3. **Queries**: every function is also implemented a second time, in the
   most naive way possible, and the two must agree bit for bit on random
   data and random queries.
4. **The checkers themselves**: the engine ships with eight deliberate bugs
   behind a hidden flag. A checker that cannot find them is not checking.

It also answers one concrete question with real data: the Gorilla paper
reports 1.37 bytes per sample. What do you actually get on public datasets?

## Results

All numbers are from runs on **2026-12-25** on an Apple M5 laptop (10 cores,
16 GB, macOS 26.6, CPython 3.12.16). Raw output is in
[`docs/results/`](docs/results/); `scripts/reproduce.sh` regenerates all of
it, including the downloads.

| What | Result |
|---|---|
| Crash recovery, 20,000 seeded scenarios | 70,248 simulated power cuts (11,634 during a write, 19,264 during a block flush, 11,063 during a checkpoint, 11,093 during compaction, 16,717 during recovery itself). 23,996,477 acknowledged samples, 81,143,358 sample comparisons after 188,379 recoveries. **0 acknowledged samples lost, 0 wrong values, 0 half-applied batches.** 5,911 torn log tails were detected and cut off. |
| Queries vs naive reference | 300,000 random queries over 1,000 random databases (2,956,950 samples, 5,345 blocks, 1,169 reopens), 10,706,255 result points compared by bit pattern. **0 mismatches.** |
| Codec round trip | 2,961,176 random chunks, 22,709,224 samples. **All bit-exact.** Also every chunk of every real dataset below. |
| Planted bugs | **8 of 8 caught** ([table](#do-the-checkers-work-planted-bugs)) |
| Compression on real data | **2.52 to 6.99 bytes per sample** depending on the dataset (raw is 16). The paper's 1.37 was not reached on any of them; [why](#compression-on-real-data-and-why-it-is-not-137) |
| Throughput | Ingest with fsync: 133,774 samples/s. Query scan: 1.2 to 1.6 million samples/s. Measured on a busy machine; see [Throughput](#throughput). |

## Quick start

```bash
python3 -m venv .venv && .venv/bin/pip install -e .     # Python 3.11+, no dependencies
```

The repository includes a small piece of real data (400 minutes of a
household's electricity readings), so this works offline:

```console
$ chronodb ingest ./db tests/fixtures/uci_power_400.lp --precision s
400 lines: 2,800 samples written in 0.01 s (191,296 samples/s)

$ chronodb series ./db
power_active_kw{site="sceaux"}
power_current_a{site="sceaux"}
power_reactive_kw{site="sceaux"}
power_sub1_wh{site="sceaux"}
power_sub2_wh{site="sceaux"}
power_sub3_wh{site="sceaux"}
power_voltage{site="sceaux"}

$ chronodb query ./db 'avg_over_time(power_voltage[1h])' --step 1h
{site="sceaux"}  (7 points)
  2006-12-16T17:24:00Z  234.84
  2006-12-16T18:24:00Z  234.9195
  2006-12-16T19:24:00Z  233.9155
  2006-12-16T20:24:00Z  232.96566666666666
  2006-12-16T21:24:00Z  235.84566666666666
  2006-12-16T22:24:00Z  237.1185
  2006-12-16T23:24:00Z  240.07066666666665

$ chronodb verify ./db
checked 3 blocks (21 chunks, 1,932 samples) and 2 log segments (2 records): no damage found
```

(Output pasted from a run on 2026-12-25.)

Input is [InfluxDB line protocol](https://docs.influxdata.com/influxdb/v2/reference/syntax/line-protocol/):

```
power,site=sceaux voltage=234.84,current_a=18.4 1166289840
```

Each numeric field becomes its own series, named `measurement_field`, with
the tags as labels. Text fields are refused, not silently dropped.

Other commands: `stats` (sizes and bytes per sample), `flush`, `compact`,
`measure FILE` (compress a file and show where the bits went), `bench FILE`,
`serve` (HTTP on this machine only), and the three checkers `codectest`,
`crashtest`, `difftest`. Every command has `--help`; most have `--json`.

### Queries

| Form | Meaning |
|---|---|
| `cpu_usage{host="a", zone!="eu", path=~"/api/.*"}` | Series by label. `=`, `!=`, `=~`, `!~`; regular expressions must match the whole value |
| `rate(x[5m])`, `increase(x[5m])` | Per-second increase of a counter (resets handled), and total increase |
| `sum_over_time`, `avg_over_time`, `min_over_time`, `max_over_time`, `count_over_time`, `last_over_time` | Over the window `(t - w, t]`. `avg_over_time(x[1h])` with `--step 1h` is downsampling |
| `quantile_over_time(0.99, x[1h])` | Linear interpolation between ranks |
| `sum by (zone) (...)`, also `avg`, `min`, `max`, `count` | Combine series that share the `by` labels |

Without `--step` a plain selector prints the stored samples. With `--step`
the expression is evaluated at every step from `--start` to `--end`.

### HTTP (loopback only)

```console
$ chronodb serve ./db --port 8428
$ curl -s --data-binary @tests/fixtures/noaa_lga_300.lp 'http://127.0.0.1:8428/write?precision=s'
{"accepted": 1133, "duplicate": 0, "out_of_order": 0, "too_old": 0}
$ curl -sG 'http://127.0.0.1:8428/query' --data-urlencode 'q=max_over_time(weather_temp_c[6h])' --data-urlencode 'step=6h'
```

`serve` refuses any address that is not loopback, and refuses requests whose
`Host` header is not a loopback name (so a web page on another site cannot
reach it by DNS rebinding). There is no authentication, which is exactly why
it will not listen anywhere else.

## Compression on real data, and why it is not 1.37

`chronodb measure` compresses each series in chunks of 120 samples exactly
as the database does, decodes every chunk again to prove nothing was lost,
and reports where the bits went. Timestamps are in seconds, as in the paper.
Run on 2026-12-25:

| Dataset (all downloaded, checksums in `docs/results/datasets.txt`) | Samples | Bytes per sample | Timestamps that cost 1 bit | Values that cost 1 bit (unchanged) | Avg bits for a changed value |
|---|---:|---:|---:|---:|---:|
| NYC taxi passengers, every 30 min (NAB `nyc_taxi`) | 10,320 | **2.52** | 99.16% | 0.01% | 16.7 / 25.5 |
| Household electricity, 7 readings a minute for 4 years (UCI) | 14,344,960 | **3.25** | 99.15% | 50.97% | 47.1 / 54.1 |
| All 47 real-world series in NAB (server metrics, traffic, tweet counts, ad prices) | 321,157 | **3.65** | 96.76% | 15.49% | 31.2 / 32.6 |
| The 17 AWS CloudWatch server metrics in NAB | 67,718 | **5.58** | 99.09% | 16.81% | 50.9 / 54.5 |
| Weather at LaGuardia airport, 2023 (NOAA ISD) | 51,371 | **6.99** | 20.52% | 41.81% | 56.3 / 54.4 |
| *Gorilla paper, Facebook's monitoring data* | | *1.37* | *about 96%* | *about 51%* | *26.6 / 36.9* |

(The last column is "fits the previous value's bit window / needs a new
window", control bits included as my tool counts them.)

One real run, pasted:

```console
$ chronodb measure uci_power.lp --precision s --unit s
14,344,960 samples in 7 series, chunks of up to 120, timestamps in s
46,582,305 bytes = 3.247 bytes per sample (4.9x smaller than 16 raw bytes)
  per sample: timestamps 1.06 bits, values 23.69 bits, chunk headers 1.20 bits
  timestamps: 99.15% 1 bit (on schedule), 0.84% 9 bits, 0.0% 12 bits, 0.0% 16 bits, 0.0% 36 bits
  values:     50.97% 1 bit (unchanged), 44.98% '10' same window, 4.04% '11' new window
  average size of a changed value: 47.1 bits in the same window, 54.1 bits with a new window
  every chunk decoded back to the exact input bits
```

What the numbers say:

* **The timestamp half works as advertised.** Four of five datasets beat or
  match the paper's 96% of timestamps in one bit; timestamps cost just over one
  bits each (1.1 to 1.5). The codec is doing its job.
* **The value half depends entirely on the data.** The electricity data
  repeats a value exactly as often as Facebook's did (51%), and still needs
  3.25 bytes, because its changed values are decimals like `234.84`. Those
  have no short binary form, so the XOR of two neighbours has about 45
  meaningful bits. The taxi data never repeats (0.01%) but is whole numbers,
  whose XORs are short (16.7 bits), and it compresses best of all.
* **Irregular data breaks the timestamp trick.** Weather observations come
  at :51 past the hour with extra reports in between. Only 20.5% of
  timestamps are "on schedule", and timestamps alone cost 21.9 bits a
  sample.
* **Chunk size is not the explanation.** Each chunk starts with 18 bytes of
  header (1.2 bits a sample at 120 samples). Going from 120 to 10,000
  samples per chunk moves the taxi data from 2.52 to 2.36 bytes and makes
  the AWS data *worse* (5.58 to 5.83), because one stale bit window is
  reused for longer. Full sweep in `docs/results/measure-chunk-size.txt`.
* **Milliseconds cost little on regular data** (taxi 2.52 to 2.55) and more
  on irregular data (weather 6.99 to 7.82).

So is 1.37 wrong? I cannot tell, and I do not claim so. The paper measured
Facebook's own fleet: mostly integer-valued counters and gauges sampled on a
fixed schedule, many of them flat. None of my datasets is that. One thing I
could not reconcile from the paper's text alone: its own Figure 5 shares
(51% at 1 bit, 30% at 26.6 bits, 19% at 36.9 bits) multiply out to about 15.5
bits per value, which is already more than 1.37 bytes. The two numbers are
presumably from different samples or weightings; the paper does not say.

Inside a real database the cost is a little higher, because blocks also hold
an index and checksums: the same NAB data ingested with one-day blocks takes
4.11 bytes per sample on disk, the electricity data 3.60, the weather data
8.37 (`docs/results/database-size.txt`, `bench-uci.json`).

One honest non-result: I tried letting the encoder open a new bit window
whenever that was cheaper than reusing the old one (the paper always reuses
when it can). It saved 2 to 11% on three datasets and nothing on the taxi
data. I left it out so that the format stays the one the paper describes;
the experiment's code and output were not kept, so it is not in
`docs/results/`.

## Do the checkers work? Planted bugs

`--bug NAME` (hidden from `--help`) switches on one deliberate bug. Seeds
that caught it, from `docs/results/*-<bug>.json`:

| Planted bug | `codectest` (1,000 seeds) | `crashtest` (2,000 seeds) | `difftest` (200 seeds) |
|---|---:|---:|---:|
| `dod-boundary`: timestamp bucket edge off by one | **1,000** | 159 | 118 |
| `xor-window`: reuse a bit window when only the leading zeros fit | **1,000** | 2,000 | 199 |
| `skip-wal-fsync`: acknowledge a write before the log is on disk | 0 | **850** | 0 |
| `early-wal-truncate`: trim the log before the new block is durable | 0 | **1,156** | 0 |
| `compact-drop-last`: compaction drops a block's last sample | 0 | **2,000** | 139 |
| `window-closed-left`: window includes its left edge | 0 | 0 | **193** |
| `rate-ignore-reset`: `rate` ignores counter resets | 0 | 0 | **200** |
| `stale-lookback`: a selector returns samples of any age | 0 | 0 | **200** |

The zeros matter as much as the hits. A missing `fsync` is invisible to
every test that does not cut the power (`difftest`: 0 of 200), and a wrong
window edge is invisible to the crash harness. Each kind of bug needs its
own kind of test.

### What the crash harness found in my own code

Seed 107 of an early run failed with *"one series has two numbers"*. The
sequence: every sample of a series moves into a block, so the series is
dropped from memory; power fails before the log is trimmed; after restart
the series is written again and gets a new number. The log now defines the
same series twice. My recovery code treated that as corruption and refused
to open a perfectly healthy database. The fix makes the second number an
alias of the first; `test_a_series_can_come_back_under_a_new_number`
reproduces it without randomness. (I later read that Prometheus hits the
same case and handles it the same way, by mapping the references during
replay; see Sources.)

## How it works

```
write ──► log record (CRC, fsync) ──► head: open chunk (lists) ──► closed chunks (Gorilla bytes)
                                                                        │ head spans 1.5 block ranges
                                                                        ▼
query ◄── label index + chunks ◄── blocks/b0000000012/{chunks,index,meta.json} ◄── flush
                                        │ 3 / 9 / 27 block ranges
                                        ▼
                                   compaction, retention
```

**Codec** (`gorilla.py`). Timestamps: store the change in the gap between
samples; a sensor on a fixed schedule gives zero, which is one bit. Values:
XOR each float with the previous one; equal values give zero (one bit),
otherwise store only the bits between the leading and trailing zeros.

**Write path** (`db.py`, `wal.py`). A batch becomes one checksummed log
record, fsynced before `append` returns. Then the samples go into the head.
A series' open chunk is two plain Python lists; at 120 samples (or at a
block boundary) it is compressed and closed.

**Blocks** (`block.py`). When the head spans one and a half block ranges
(default range: two hours) the oldest range is written out as a block: a
directory with a `chunks` file, an `index` file (series, their chunks, and
for every `label=value` the list of series that have it), and `meta.json`.
It is written under a `.tmp` name, fsynced and renamed, so a block is either
complete or absent. Then the log is replaced by a checkpoint of what is
still in the head.

**Compaction and retention**. Neighbouring blocks merge into blocks of 3, 9
and 27 block ranges, re-packing chunks. A merged block records its parents,
so a crash between "write child" and "delete parents" is repaired on open.
Retention deletes whole blocks that are entirely older than the limit.

**Recovery**. Delete temporary leftovers, load blocks, finish interrupted
deletions, replay the log from the newest checkpoint, skip samples that are
already in a block, cut off a torn final record. Damage anywhere else is
reported with file and byte offset and the database refuses to open.

**Queries** (`ql.py`, `engine.py`). A hand-written parser; evaluation finds
each window with two binary searches over the decoded samples.

`docs/WALKTHROUGH.md` goes through every file and has five interview
questions with honest answers.

## Design decisions and trade-offs

* **All file access goes through one small interface** (`fs.py`) with two
  implementations: the real disk and a simulated one that keeps "what was
  written" apart from "what was synced". This is what makes crash testing
  possible, and it is also why there is no `mmap`.
* **fsync per write by default.** Gorilla deliberately does not do this: the
  paper says its log "is not a write-ahead-log" and that a crash may lose a
  second or two of data, a trade it makes for write availability. I chose
  the opposite because a durability promise is something a harness can
  check. `--no-sync` gives the Gorilla behaviour.
* **Out-of-order samples are refused**, not merged. That keeps blocks from
  ever overlapping, so reading is a simple concatenation. It also means a
  late sample is lost unless the sender retries in order; the refusal is
  reported and counted (exit code 1 from `ingest`).
* **`rate` does not extrapolate.** Prometheus extends the measured increase
  to the edges of the window; chronodb divides the increase by the time
  between the first and last sample. Simpler to specify and to check, but
  the numbers differ from Prometheus's for the same data.
* **Exact sums.** Aggregations use `math.fsum`, so results do not depend on
  the order series are stored in. Without that, a bit-for-bit comparison
  with a differently written reference would be impossible.
* **Compaction runs inside the write that triggers it.** No background
  thread, so every interleaving the crash harness explores is one that can
  really happen. The cost: that write is slow.
* **The chunk header is fixed-size** (count, first timestamp, first value:
  18 bytes) where the paper uses a 14-bit first delta. Chunks stand alone
  and can be decoded without knowing their block.

## Throughput

`chronodb bench` on the full electricity dataset (2,049,280 lines,
14,344,960 samples, 261 MB of text), 2026-12-25, one-day blocks. The laptop
was on mains power with low power mode off, but **not idle**: the load
average was 6.8 before and 6.0 after (other jobs were running), so treat
these as lower bounds. Wall-clock and CPU time agreed within 1%.

| Step | Result |
|---|---|
| Parse line protocol only | 930,309 samples/s (16.9 MB/s) |
| Ingest: parse, log with fsync every 5,000 lines, compress, flush, compact | 133,774 samples/s (19,111 lines/s); 410 fsynced batches, 58 blocks, 689 compactions |
| Reopen (replay 8,841 samples from the log, load 58 block indexes) | 0.17 s |
| Read one whole series back (2,049,280 samples, 17,083 chunks) | 1.36 s = 1,503,371 samples/s |
| `avg_over_time`, one-week windows over the same series | 1.33 s = 1,545,711 samples/s |
| `quantile_over_time(0.99)`, same | 1.64 s = 1,246,962 samples/s |

Query time is almost all chunk decoding: the average is no slower than the
raw read. A second run of the same query was no faster, because the query
touches 17,083 chunks and the cache of decoded chunks holds 4,096. An
earlier run of the same benchmark under load averages near 24 measured
102,209 samples/s for ingest (that output was overwritten by the rerun),
which shows how much the conditions matter.

I did not benchmark Prometheus, InfluxDB or Gorilla on this machine. They
are compiled and I expect them to be far faster; this is an interpreter
pushing bits one field at a time.

## Exit codes

| Code | Meaning |
|---|---|
| 0 | Success |
| 1 | Findings: `verify` found damage; `ingest` skipped bad lines or refused samples; a checker found a failure |
| 2 | Usage error: bad flag value, bad query, settings that do not match the database |
| 3 | Cannot run: missing file or database, corrupted database, database in use, I/O error |
| 130 | Interrupted with Ctrl-C |

Errors are one plain line on stderr, never a traceback.

## Limitations

Compared with the systems it imitates, chronodb falls short in these ways:

* **Speed.** Pure Python. Fine for millions of samples, not billions.
* **Single process.** One process holds a lock on the directory. Inside it,
  one lock guards everything, so readers wait for writers.
* **No out-of-order writes, no deletes, no updates.** Prometheus has
  tombstones for deletes; chronodb has nothing.
* **Indexes are loaded whole into memory** when a database opens.
  Prometheus's index format has a symbol table and an offset table so that
  only part is loaded; mine is one file with one checksum.
* **Series that stop are forgotten only when their data leaves the head**;
  there is no limit on the number of series, and no protection against
  label values that never repeat.
* **Query language is a small subset.** No arithmetic between series, no
  `histogram_quantile`, no subqueries, no offsets, no staleness markers.
  Results are not checked against Prometheus itself: the reference
  implementation is mine too, so a rule I misunderstood would be wrong in
  both. Hand-computed unit tests cover that only partly.
* **Regular expressions use Python's backtracking `re`.** A hostile pattern
  can be slow. Patterns are capped at 256 characters and the server only
  listens on loopback; that limits the damage, it does not remove it.
* **Durability is as good as `fsync`.** On macOS `fsync` does not force the
  drive's own cache to flush (`F_FULLFSYNC` does, and is not used). The
  simulated disk models lost un-synced data, lost directory entries and torn
  writes. It does not model a drive that reorders synced writes, or bit rot
  under a valid checksum.
* **Crash testing is simulation.** No real machine was unplugged. The real
  disk path is covered by ordinary tests and by `verify` on the databases
  built from real data, not by fault injection.
* **CI has not run yet.** The workflow file is included, but this
  repository has only been tested locally on macOS with Python 3.12.
  Windows and Linux behaviour is designed for (no directory fsync on
  Windows, files closed before rename) but unverified.
* **Compression was measured on five public datasets**, not on a monitoring
  fleet like the one in the paper.

## Sources

Read while building this (each URL was opened, except where noted):

* T. Pelkonen et al., *Gorilla: A Fast, Scalable, In-Memory Time Series
  Database*, VLDB 2015: <https://www.vldb.org/pvldb/vol8/p1816-teller.pdf>.
  Source of the codec, the 1.37 figure and the bucket sizes.
* G. Vernekar, *Prometheus TSDB* blog series:
  [the head block](https://ganeshvernekar.com/blog/prometheus-tsdb-the-head-block/),
  [WAL and checkpoint](https://ganeshvernekar.com/blog/prometheus-tsdb-wal-and-checkpoint/),
  [compaction and retention](https://ganeshvernekar.com/blog/prometheus-tsdb-compaction-and-retention/).
  Source of the head/WAL/checkpoint/block structure and the 3x compaction
  ranges.
* Prometheus index format:
  <https://github.com/prometheus/prometheus/blob/main/tsdb/docs/format/index.md>.
* Prometheus query documentation:
  [basics](https://prometheus.io/docs/prometheus/latest/querying/basics/),
  [functions](https://prometheus.io/docs/prometheus/latest/querying/functions/).
* InfluxDB line protocol:
  <https://docs.influxdata.com/influxdb/v2/reference/syntax/line-protocol/>.
* F. Reinartz, *Writing a Time Series Database from Scratch*,
  `https://fabxc.org/tsdb/`: **would not load** when I tried (the host name
  did not resolve), so nothing here relies on it.

Data:

* Numenta Anomaly Benchmark, <https://github.com/numenta/NAB>, files under
  `data/real*` at commit `ea702d75cc2258d9d7dd35ca8e5e2539d71f3140`.
* G. Hebrail and A. Berard, *Individual household electric power
  consumption*, UCI Machine Learning Repository,
  <https://doi.org/10.24432/C58K54> (CC BY 4.0).
* NOAA Integrated Surface Database, global-hourly, station 725030-14732
  (LaGuardia), year 2023, from the `noaa-global-hourly-pds` public bucket.

## Project layout

```
chronodb/
  gorilla.py      the codec
  labels.py       label sets and matchers
  lineproto.py    line-protocol parser
  timeutil.py     durations and times
  fs.py           file layer: real disk, and a disk that can lose power
  wal.py          write-ahead log
  block.py        immutable blocks and their index
  db.py           the engine: head, flush, compaction, retention, recovery
  verify.py       offline integrity check
  ql.py           query parser
  engine.py       query evaluation
  reference.py    naive second implementation of every query
  codectest.py    codec property checker
  crashtest.py    power-cut harness
  difftest.py     engine vs reference on random data
  faults.py       the eight planted bugs
  measure.py      bytes-per-sample breakdown
  bench.py        throughput benchmark
  server.py       loopback HTTP endpoint
  cli.py          command line
scripts/
  fetch_datasets.py     download the public datasets (https, allowlisted hosts, size caps)
  convert_datasets.py   turn them into line protocol
  reproduce.sh          regenerate docs/results/
tests/                  pytest suite and two small real-data fixtures
docs/WALKTHROUGH.md     file-by-file explanation and interview questions
docs/results/           raw output behind every number above
examples/quickstart.py  using chronodb as a library
```

## Running the tests

```bash
python3.12 -m venv .venv && .venv/bin/pip install -e ".[dev]"
.venv/bin/ruff check . && .venv/bin/ruff format --check .
.venv/bin/pytest -q                      # 382 tests (1 is Windows-only), about 40 s
.venv/bin/chronodb crashtest --seeds 1000 --workers 4
.venv/bin/chronodb difftest --seeds 30 --queries 200 --workers 4
.venv/bin/chronodb codectest --seeds 300
```

The tests never use the network. The suite includes small runs of all three
checkers and of every planted bug.

## License

MIT. See [LICENSE](LICENSE).
