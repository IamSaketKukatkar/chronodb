# Walkthrough

How chronodb works, file by file, in the order a sample travels through it,
followed by likely interview questions with honest answers.

## The big picture

```
   line protocol text                                  query text
          │                                                 │
          ▼                                                 ▼
   lineproto.py  ──►  (labels, time, value)            ql.py  ──►  expression tree
          │                                                 │
          ▼                                                 ▼
   ┌─────────────────────────────── db.py ──────────────────────────────────┐
   │ 1. append to the log, fsync          wal.py     wal/00000007.log       │
   │ 2. add to the head (memory)                                            │
   │      open chunk: plain lists                                           │
   │      closed chunks: Gorilla bytes    gorilla.py                        │
   │ 3. head long enough?  write a block  block.py   blocks/b0000000012/    │
   │      then swap the log for a checkpoint                                │
   │ 4. merge neighbouring blocks (compaction), delete old ones (retention) │
   │                                                                        │
   │ select(matchers, from, to)  ◄────────────────────  engine.py           │
   └────────────────────────────────────────────────────────────────────────┘
                          │ every file operation goes through
                          ▼
            fs.py:  OsFileSystem (real disk)   or
                    MemFileSystem (simulated disk that can lose power)

   Checking it:   codectest.py   random chunks through the codec
                  crashtest.py   power cuts on the simulated disk
                  difftest.py    random queries, engine vs reference.py
                  faults.py      eight deliberate bugs the three must catch
```

The design choice everything else leans on: **the engine never touches the
operating system directly.** It calls the dozen methods in `fs.py`. Swap in
`MemFileSystem` and the same engine code runs on a disk the tests can
unplug at any file operation.

## 1. `gorilla.py`: the codec

One chunk holds up to 65,535 samples of one series as a stream of bits.

* **Header**: 16 bits of sample count, the first timestamp whole (64 bits),
  the first value whole (64 bits). 18 bytes.
* **Timestamps** (`encode_chunk`, the `dod` branches). Sensors report on a
  schedule, so the gap between samples is nearly constant, and the *change*
  in the gap (the "delta of deltas") is nearly always zero. Zero is written
  as one `0` bit. Small changes get a short prefix and a few bits; the
  ranges ([-63, 64] in 7 bits, [-255, 256] in 9, [-2047, 2048] in 12, else 32)
  are the paper's. The odd-looking asymmetric ranges come from storing
  `value + 63` as an unsigned number.
* **Values**. XOR the 64 bits of each float with the previous float. Equal
  values give zero: one `0` bit. Otherwise the XOR has a run of zeros at the
  top (same sign and exponent) and usually at the bottom (short decimals,
  integers). Only the middle "meaningful" bits are stored. If they fit
  inside the previous value's window, the code is `10` + bits; if not, `11`
  + 5 bits (leading zeros) + 6 bits (length) + bits.
* **Two corner cases** the paper leaves open. A length of 64 does not fit in
  6 bits, so 64 is stored as 0 (`(field & 63) or 64` on the way back).
  Leading zeros are capped at 31 because the field is 5 bits; the extra
  zeros are simply stored as meaningful bits.
* **`fits(prev_delta, delta)`**: a jump too large for the 32-bit bucket
  cannot be encoded. The engine asks first and starts a new chunk instead.
* **How the bits are packed**. The encoder shifts everything into one
  Python integer (`acc`) and moves whole bytes out to a `bytearray` every
  512 bits so the integer stays small. The decoder does the reverse: it
  keeps at least 120 unread bits loaded (one sample needs at most 113) and
  reads fields by shifting. Past the end of the data it loads zeros, then
  checks afterwards that it did not use more bits than existed.
* **`decode_chunk` never trusts its input**. Too short, a zero count, a
  window before any window was defined, bits running out, bytes left over,
  a timestamp outside 64 bits: each raises `CorruptionError`. A test feeds
  it thousands of damaged chunks and requires that nothing else is raised.
* Optional `stats` list: counts how many timestamps and values fell in each
  bucket and how many bits each part used. `measure.py` turns that into the
  tables in the README. A test checks the counts add up to the real size.

## 2. `labels.py`, `timeutil.py`, `lineproto.py`: input

* A series is identified by its labels. `make_labels` validates them and
  returns a sorted tuple of pairs, so equal label sets are equal tuples and
  can be dictionary keys. The metric name is the label `__name__`. A label
  with an empty value is the same as no label.
* `Matcher` is one condition (`=`, `!=`, `=~`, `!~`). Regular expressions
  must match the whole value (`fullmatch`). A missing label counts as `""`.
* `parse_duration("1h30m")` gives milliseconds; `parse_time` accepts either
  integer milliseconds or an ISO-8601 time.
* `parse_line` reads one line of InfluxDB line protocol. Each numeric field
  becomes one sample of the series `measurement_field` with the tags as
  labels. There is a fast path (`str.split`) for lines with no backslash or
  quote, and a cache of validated label sets, because a file usually repeats
  the same few series millions of times.

## 3. `fs.py`: the file layer

`FileSystem` lists the operations the engine may use: `create`, `read`,
`open_read`, `replace` (atomic rename), `remove`, `rmtree`, `truncate`,
`sync_dir`, `lock`. A writable file has `write`, `sync`, `close`.

**`OsFileSystem`** is the real disk. Files are opened unbuffered, `sync` is
`os.fsync`, `sync_dir` fsyncs the directory (skipped on Windows, which does
not allow it), `lock` is `flock` on POSIX and `msvcrt.locking` on Windows.

**`MemFileSystem`** keeps two versions of everything:

* a file has `data` (what a reader sees) and `durable` (what the last
  `sync()` saved);
* a directory has `entries`, `durable` entries, and a `log` of changes since
  its last `sync_dir`.

`crash()` builds the disk a real power cut could leave: each directory keeps
its durable names plus a random prefix of its un-synced changes; each file
keeps its durable bytes plus none, all, or part of the un-synced tail, and
the end of a partial tail may be garbage. Setting `crash_at = n` makes the
n-th mutating operation raise `PowerCut`, and from then on every operation
raises it too (nothing reaches a dead disk) until `crash()` is called.
`PowerCut` derives from `BaseException` so an `except Exception` in the
engine cannot swallow it.

## 4. `wal.py`: the write-ahead log

* A segment file is a 20-byte header (magic, version, flags, CRC) followed
  by records. A record is `length | CRC-32 | payload`. One `append()` call
  is one record, so a batch is atomic: after a crash its checksum either
  matches (all there) or does not (all gone).
* The payload lists any series this batch introduces (number + labels), then
  the samples as (series number, timestamp, value), 20 bytes each.
* `scan_segment` reads records until something is wrong and reports where.
  It never raises on bad data. The *caller* decides what a bad record means.
* `WalWriter` starts a new segment when the current one is full, and fsyncs
  the old one first. That gives recovery a simple rule: only the newest
  segment may end in a torn record.
* `write_checkpoint` writes a segment flagged CHECKPOINT holding a snapshot
  of the head, through a temporary file and a rename, so it is whole or
  absent.

## 5. `block.py`: immutable blocks

A block is a directory with three files.

* `chunks`: every compressed chunk, each framed as `length | CRC-32 | bytes`.
* `index`: a table of strings (each label name and value stored once), the
  series in sorted order with the position, time range and sample count of
  each of their chunks, and the **postings**: for every `label=value` pair,
  the list of series that carry it. One CRC over the whole file.
* `meta.json`: time range, counts, compaction level, and the blocks this
  one was merged from.

`BlockWriter` writes into `b0000000012.tmp/`, fsyncs each file and the
directory, renames it to `b0000000012/` and fsyncs the parent. A visible
block is therefore always complete. `Block` loads the index into memory on
open, checks the two file sizes against `meta.json` and the `chunks` header,
and reads chunks on demand, verifying each one's checksum every time.

`Block.select(matchers)` is where the index pays off: every `label="value"`
matcher becomes a postings lookup, the lists are intersected, and only the
survivors are checked against the remaining matchers.

## 6. `db.py`: the engine

**`append(batch)`**

1. Check every sample: the timestamp must be a 64-bit integer, newer than
   the series' last sample (else *out of order*; same time and value is a
   harmless *duplicate*), and not older than the newest block (*too old*).
2. Encode the accepted samples and any new series as one log record, write
   it, fsync it. Only after this does anything change in memory, so a
   failed write leaves the database exactly as it was.
3. Add each sample to its series in the head (`_add`).
4. `_maintain`: flush if the head now spans 1.5 block ranges.

**The head.** Per series (`_Series`): a list of closed chunks (compressed
bytes) and the open chunk as two plain lists. `_add` closes the open chunk
when it has 120 samples, when the next sample falls in a new block range, or
when `fits()` says the time jump cannot be encoded. Chunks never straddle a
block-range boundary, which is what lets a flush move whole chunks.

**`_flush_before(boundary)`** moves every chunk older than the boundary
into a `BlockWriter`, forgets series that have nothing left, and records
the new block. `min_valid` becomes the block's last timestamp + 1: nothing
older may be written from now on, so blocks never overlap.

**`_checkpoint`** then replaces the log: write a checkpoint segment holding
the remaining head, start a fresh segment after it, delete the older ones.
The order matters. Block first, then checkpoint, then delete. A crash
between any two steps leaves the old log in place, and replaying it is safe
because of the next point.

**`_recover`** (on open):

1. Delete `.tmp` and `.del` leftovers. Load every block. If block X lists
   block Y as a source and Y still exists, a crash interrupted Y's deletion:
   delete it now. Check no two blocks overlap.
2. Find the newest checkpoint segment; delete segments before it.
3. Replay the rest. A sample older than `min_valid` is already in a block:
   skip it. A bad record in the newest segment is a torn write: cut the file
   there, remember what was dropped (`recovery.torn_tail`). A bad record
   anywhere else is real damage: refuse to open and name the file and byte.
4. Always start a new segment, never append to an old one.

**Compaction** (`_plan`, `_compact`). Time is cut into windows of 3, 9 and
27 block ranges. When a window holds two or more blocks and no more data can
arrive for it, they are merged: every series is decoded, concatenated and
re-packed into full 120-sample chunks by `pack_chunks`. The merged block
lists its parents in `sources`; the parents are renamed to `.del` and
removed.

**Retention** deletes whole blocks whose newest sample is older than
`newest - retention`, except the newest block.

**`select(matchers, mint, maxt)`** is the only read path. For each block
that overlaps the time range it asks the index for matching series, reads
only chunks that overlap, decodes them through a small LRU cache, and trims
to the range with `bisect`. Then the same for the head. Results from blocks
(oldest first) and the head are simply concatenated, because they never
overlap in time.

Any I/O error during a flush or compaction marks the handle as broken: later
calls say "close and reopen". Reopening rebuilds everything from disk.

## 7. `verify.py`: offline check

Reads every block and log segment without going through `DB.open`, so it
works on a database too damaged to open, and changes nothing. For each chunk:
checksum, decode, and compare count and time range with the index. For each
block: postings recomputed from the series list must equal the stored
postings; counts must equal `meta.json`. It separates *problems* (damage)
from *notes* (what a crash normally leaves, which the next open cleans up).

## 8. `ql.py`, `engine.py`: queries

* `ql.py` is a tokenizer (one regular expression) and a recursive-descent
  parser producing `Selector`, `Call` and `Aggregate` nodes. `str(node)`
  prints text that parses back to the same tree; the differential tester
  depends on that.
* `engine.py` evaluates a tree at every step of a range. For each series it
  fetches the samples once, then finds each window's edges with two binary
  searches (`bisect_right`). A window is `(t - w, t]`: open on the left so
  that back-to-back windows never count a sample twice.
* Sums use `math.fsum`, which returns the correctly rounded sum whatever
  the order of the inputs. That is what makes a bit-for-bit comparison with
  a differently written reference possible at all.

## 9. `reference.py` and `difftest.py`: the differential test

`Reference` stores samples in a dict of lists and evaluates the same
expression tree in the dumbest way available: test every series against
every matcher, test every sample against both edges of every window, add
with exact fractions. `difftest.py` generates random series (counters with
resets, gauges, gaps, jitter, Unicode labels), writes them to both, flushes,
compacts and reopens the engine at random, then runs random queries on both
and compares every point by its 64-bit pattern.

## 10. `crashtest.py`: the crash harness

One scenario: run a random workload on `MemFileSystem` with a power cut
scheduled at a random operation; after the cut call `crash()`, reopen, and
compare the database with a dict of what was acknowledged. A batch that was
in flight may be present or absent, but not half present. Repeat with
another cut, sometimes within a dozen operations so that it lands inside
recovery. The engine exposes `db.phase` so the report can say how many cuts
hit an append, a block write, a checkpoint, a compaction or a recovery.

## 11. `faults.py`: planted bugs

Eight named bugs, each one `if faults.on("name")` at the relevant line:
two in the codec, three in storage, three in queries. Each harness is run
with each bug and must fail. This is the evidence that a clean run means
something.

## 12. The rest

* `measure.py`: compress a series in chunks with statistics on, re-decode
  every chunk and compare bits, summarise where the bits went.
* `bench.py`: parse, ingest, reopen and query timings on a real file, wall
  clock and CPU time both.
* `server.py`: `http.server` bound to loopback only, with a Host-header
  check. `/write` is all-or-nothing per request.
* `cli.py`: argparse. Every numeric flag has a type function that rejects
  nonsense with a one-line message; `main` maps exceptions to exit codes.

## Interview questions

**1. Walk me through what happens between `append()` returning and the
power failing. Why is the data safe?**

The batch is one log record: length, CRC-32, payload. It is written and
`fsync`ed before `append` touches memory or returns. After the cut, recovery
reads the log; the record's checksum matches, so its samples go back into
the head. If the cut came *during* the write, the checksum fails (or the
length runs past the end of the file), recovery treats it as a torn tail,
cuts it off and reports it. That batch was never acknowledged, so nothing
promised is lost. Honest caveats: on macOS `fsync` does not force the
drive's own cache (that needs `F_FULLFSYNC`, which I do not call), and the
simulated disk models un-synced data loss and torn tails, not a drive that
lies about having flushed.

**2. Your crash harness passed. How do you know it would have failed?**

Three ways. First, planted bugs: skipping the log fsync, trimming the log
before the block is durable, and dropping a sample in compaction are each
switched on and the harness must report lost samples; it does, for 42%, 58%
and 100% of scenarios. Second, it failed for real: it found that a series
could be defined twice in the log under two numbers and I had treated that
as corruption (details in the README). Third, there is a non-random test
that cuts the power at every single file operation of a fixed workload, so
coverage does not depend on luck.

**3. Gorilla reports 1.37 bytes per sample. You got 2.5 to 7. Is your
implementation worse?**

No; the data is different, and the codec's own statistics show where. The
paper says 96% of its timestamps and 51% of its values cost a single bit.
On NYC taxi counts my timestamps do better (99.2% one bit), but only 0.01%
of values repeat, because a count of passengers changes every half hour. The
household power data has exactly the paper's 51% of unchanged values, yet
lands at 3.25 bytes, because its changed values are decimals like 234.84
whose XOR has about 45 meaningful bits. I also store an 18-byte header per
120-sample chunk (1.2 bits per sample) where the paper amortises a header
over a two-hour block. I have not measured Facebook's data and cannot
reproduce 1.37.

**4. Why is the differential test convincing if you wrote both sides?**

Because the two sides share almost no code and the engine's side contains
everything that is hard. The engine parses text, uses the label index,
writes a log, encodes and decodes chunks, merges blocks and memory, runs
compaction, and finds windows by binary search. The reference keeps plain
lists and tests every sample against every window. They agree bit for bit
on 300,000 queries. What it cannot catch is a wrong *definition* that I
wrote into both, for example if I had misread how a quantile interpolates.
Those are covered by hand-worked unit tests and a check against Python's
`statistics.median`, but not by comparison with Prometheus itself, which
is a real gap.

**5. What would you change to make this production-grade?**

In order: (a) rewrite the codec in a compiled language; pure Python encodes
about a million samples a second and that is the ceiling for everything
else. (b) Memory-map block chunks and load the index lazily, instead of
reading whole index files at open. (c) Accept out-of-order samples within a
window, which needs overlapping blocks and a merging reader. (d) Run
compaction on a background thread; it is inline now, so the write that
triggers it waits. (e) Deletions (tombstones). (f) Use a linear-time regex
engine; Python's `re` can be made to backtrack badly, so I cap pattern
length and bind to loopback only. (g) Replace the per-process lock with
proper multi-reader access.
