"""The storage engine.

Life of a sample:

1. ``append`` checks it (in order for its series, not older than data
   already written to blocks), appends the whole batch to the write-ahead
   log as one record and fsyncs it. Only then is the write acknowledged.
2. The sample goes into the *head*: per series, a short list of raw samples
   (the open chunk) and a list of closed, Gorilla-compressed chunks.
3. When the head spans one and a half block ranges, its oldest block range
   is written to disk as an immutable *block* and dropped from memory. The
   log is then replaced by a checkpoint of what is still in the head.
4. Neighbouring blocks are later merged into bigger ones (compaction), and
   blocks older than the retention period are deleted.

On open, blocks are loaded, then the log is replayed to rebuild the head.
Samples in the log that are already in a block are skipped, so a crash
between "block written" and "log trimmed" cannot duplicate or lose data.
"""

from __future__ import annotations

import json
import os
import threading
from bisect import bisect_left, bisect_right
from collections import OrderedDict
from collections.abc import Iterable
from dataclasses import dataclass, field

from chronodb import faults, wal
from chronodb.block import Block, BlockWriter, HeadChunk, block_name, parse_block_name
from chronodb.errors import ChronoError, CorruptionError, UsageError
from chronodb.fs import FileSystem, OsFileSystem
from chronodb.gorilla import DOD_MAX, DOD_MIN, INT64_MAX, INT64_MIN, decode_chunk, encode_chunk
from chronodb.labels import Labels, Matcher, labels_match, make_labels

DEFAULT_BLOCK_RANGE = 2 * 3_600_000
DEFAULT_CHUNK_SAMPLES = 120
CONFIG_FILE = "chronodb.json"
WAL_DIR = "wal"
BLOCKS_DIR = "blocks"
FORMAT_VERSION = 1
MAX_CONFIG_BYTES = 64 * 1024

SeriesData = tuple[Labels, list[int], list[float]]


@dataclass
class Options:
    """Settings for ``DB.open``.

    ``block_range`` and ``max_chunk_samples`` are fixed when a database is
    created and stored in it. Leave them ``None`` to use what is stored (or
    the defaults, for a new database).
    """

    block_range: int | None = None  # milliseconds; default two hours
    max_chunk_samples: int | None = None  # default 120
    retention: int = 0  # milliseconds; 0 keeps everything
    sync: bool = True  # fsync the log before acknowledging each write
    wal_segment_bytes: int = 16 * 1024 * 1024
    compaction_levels: int = 3  # merge up to block_range * 3**levels
    auto_compact: bool = True
    chunk_cache: int = 4096  # decoded chunks kept in memory for queries
    read_only: bool = False


@dataclass
class AppendResult:
    accepted: int = 0
    out_of_order: int = 0
    duplicate: int = 0
    too_old: int = 0

    @property
    def rejected(self) -> int:
        return self.out_of_order + self.too_old

    def add(self, other: AppendResult) -> None:
        self.accepted += other.accepted
        self.out_of_order += other.out_of_order
        self.duplicate += other.duplicate
        self.too_old += other.too_old


@dataclass
class RecoveryInfo:
    """What opening the database found and did."""

    segments_read: int = 0
    records: int = 0
    samples_replayed: int = 0
    samples_skipped: int = 0  # already in a block
    torn_tail: str | None = None  # description of a cut-off final write
    leftovers_removed: list[str] = field(default_factory=list)


class _Series:
    __slots__ = ("ref", "labels", "chunks", "ts", "vs", "last_t", "last_v", "delta", "window")

    def __init__(self, ref: int, labels: Labels) -> None:
        self.ref = ref
        self.labels = labels
        self.chunks: list[HeadChunk] = []  # closed, compressed, oldest first
        self.ts: list[int] = []  # the open chunk, uncompressed
        self.vs: list[float] = []
        self.last_t: int | None = None
        self.last_v = 0.0
        self.delta = 0
        self.window = 0

    def first_time(self) -> int | None:
        if self.chunks:
            return self.chunks[0][0]
        return self.ts[0] if self.ts else None

    def sample_count(self) -> int:
        return sum(c[2] for c in self.chunks) + len(self.ts)


def _same_value(a: float, b: float) -> bool:
    return a == b or (a != a and b != b)


class DB:
    """A time-series database in one directory. Use ``DB.open``."""

    def __init__(self, fs: FileSystem, options: Options, where: str) -> None:
        self._fs = fs
        self._opts = options
        self._where = where
        self._lock = threading.RLock()
        self._series: dict[Labels, _Series] = {}
        self._by_ref: dict[int, _Series] = {}
        self._postings: dict[tuple[str, str], set[Labels]] = {}
        self._next_ref = 1
        self._head_max: int | None = None
        self._head_min: int | None = None
        self._blocks: list[Block] = []
        self._next_block_id = 1
        self._min_valid: int | None = None
        self._wal: wal.WalWriter | None = None
        self._cache: OrderedDict[tuple, tuple[list[int], list[float]]] = OrderedDict()
        self._closed = False
        self._broken: str | None = None
        self.block_range = DEFAULT_BLOCK_RANGE
        self.max_chunk_samples = DEFAULT_CHUNK_SAMPLES
        self.recovery = RecoveryInfo()
        self.phase = "recover"  # what the engine is doing; read by the crash harness
        self.counters = {
            "appended": 0,
            "wal_bytes": 0,
            "head_flushes": 0,
            "blocks_written": 0,
            "compactions": 0,
            "blocks_deleted_by_retention": 0,
            "chunks_decoded": 0,
            "chunk_cache_hits": 0,
        }

    # ------------------------------------------------------------------
    # opening and closing
    # ------------------------------------------------------------------

    @classmethod
    def open(
        cls,
        path: str | None = None,
        options: Options | None = None,
        *,
        fs: FileSystem | None = None,
        create: bool = True,
    ) -> DB:
        """Open (and if needed create) the database in directory ``path``.

        Pass ``fs`` instead of ``path`` to run on another file layer; the
        tests pass a simulated disk.
        """
        options = options or Options()
        _check_options(options)
        if fs is None:
            if path is None:
                raise UsageError("a database directory is required")
            if os.path.exists(path) and not os.path.isdir(path):
                raise ChronoError(f"{path} is a file, not a database directory")
            if not os.path.isdir(path) or not os.path.exists(os.path.join(path, CONFIG_FILE)):
                if not create or options.read_only:
                    raise ChronoError(f"no chronodb database at {path}")
                if os.path.isdir(path) and _foreign_files(path):
                    raise ChronoError(f"{path} is not empty and is not a chronodb database")
            if not options.read_only:
                try:
                    os.makedirs(path, exist_ok=True)
                except OSError as exc:
                    raise ChronoError(f"cannot create {path}: {exc.strerror or exc}") from None
            fs = OsFileSystem(path)
        db = cls(fs, options, path or "<memory>")
        try:
            fs.lock()
        except OSError as exc:
            raise ChronoError(f"cannot open {db._where}: {exc.strerror or exc}") from None
        try:
            db._recover()
        except OSError as exc:
            db._release()
            raise ChronoError(f"cannot open {db._where}: {exc.strerror or exc}") from None
        except Exception:
            db._release()
            raise
        return db

    def _release(self) -> None:
        for block in self._blocks:
            block.close()
        if self._wal is not None:
            self._wal.close()
            self._wal = None
        self._fs.unlock()

    def close(self) -> None:
        """Make the log durable and release the directory."""
        with self._lock:
            if self._closed:
                return
            self._closed = True
            try:
                if self._wal is not None and self._broken is None:
                    self._wal.sync()
            finally:
                self._release()

    def __enter__(self) -> DB:
        return self

    def __exit__(self, *exc: object) -> None:
        self.close()

    def _check_usable(self, writing: bool = False) -> None:
        if self._closed:
            raise ChronoError("the database is closed")
        if self._broken is not None:
            raise ChronoError(
                f"the database hit an error earlier ({self._broken}); close and reopen it"
            )
        if writing and self._opts.read_only:
            raise ChronoError("the database was opened read-only")

    # ------------------------------------------------------------------
    # recovery
    # ------------------------------------------------------------------

    def _load_config(self) -> None:
        fs, opts = self._fs, self._opts
        if fs.exists(CONFIG_FILE):
            if fs.size(CONFIG_FILE) > MAX_CONFIG_BYTES:
                raise CorruptionError(f"{CONFIG_FILE} is implausibly large")
            try:
                doc = json.loads(fs.read(CONFIG_FILE).decode("utf-8"))
                version = doc["format_version"]
                block_range = doc["block_range_ms"]
                chunk = doc["max_chunk_samples"]
                if type(block_range) is not int or type(chunk) is not int:
                    raise TypeError
                if block_range < 1 or not 1 <= chunk <= 0xFFFF:
                    raise ValueError
            except (ValueError, KeyError, TypeError):
                raise CorruptionError(
                    f"{CONFIG_FILE} is not a valid chronodb settings file"
                ) from None
            if version != FORMAT_VERSION:
                raise ChronoError(f"database format {version} is not supported by this version")
            for name, given, stored in (
                ("block range", opts.block_range, block_range),
                ("chunk size", opts.max_chunk_samples, chunk),
            ):
                if given is not None and given != stored:
                    raise UsageError(
                        f"this database was created with {name} {stored}; "
                        f"it cannot be opened with {given}"
                    )
            self.block_range = block_range
            self.max_chunk_samples = chunk
            return
        if opts.read_only:
            raise ChronoError(f"no chronodb database at {self._where}")
        self.block_range = opts.block_range or DEFAULT_BLOCK_RANGE
        self.max_chunk_samples = opts.max_chunk_samples or DEFAULT_CHUNK_SAMPLES
        doc = {
            "format_version": FORMAT_VERSION,
            "block_range_ms": self.block_range,
            "max_chunk_samples": self.max_chunk_samples,
        }
        fs.mkdir(WAL_DIR)
        fs.mkdir(BLOCKS_DIR)
        f = fs.create(CONFIG_FILE + ".tmp")
        try:
            f.write((json.dumps(doc, indent=2) + "\n").encode("utf-8"))
            f.sync()
        finally:
            f.close()
        fs.replace(CONFIG_FILE + ".tmp", CONFIG_FILE)
        fs.sync_dir("")

    def _recover(self) -> None:
        fs = self._fs
        read_only = self._opts.read_only
        info = self.recovery
        self._load_config()
        if not read_only:
            fs.mkdir(WAL_DIR)
            fs.mkdir(BLOCKS_DIR)

        # --- blocks ---
        names = fs.listdir(BLOCKS_DIR) if fs.exists(BLOCKS_DIR) else []
        blocks: list[Block] = []
        highest = 0
        for name in names:
            if name.endswith((".tmp", ".del")):
                # Left by a crash: a block that was never finished, or one
                # that was being deleted.
                base = parse_block_name(name[:-4])
                if base is not None:
                    highest = max(highest, base)
                    if not read_only:
                        fs.rmtree(f"{BLOCKS_DIR}/{name}")
                        info.leftovers_removed.append(f"{BLOCKS_DIR}/{name}")
                continue
            if parse_block_name(name) is None:
                continue  # not ours; leave it alone
            block = Block(fs, BLOCKS_DIR, name)
            blocks.append(block)
            highest = max(highest, block.meta.block_id, *block.meta.sources)
        # A block that lists parents replaced them. If a parent is still
        # here, a crash interrupted its deletion; finish the job.
        replaced = {src for b in blocks for src in b.meta.sources}
        live = []
        for block in blocks:
            if block.meta.block_id in replaced:
                block.close()
                if not read_only:
                    self._delete_block_dir(block.name)
                    info.leftovers_removed.append(block.path)
            else:
                live.append(block)
        live.sort(key=lambda b: b.meta.mint)
        for a, b in zip(live, live[1:], strict=False):
            if b.meta.mint <= a.meta.maxt:
                raise CorruptionError(
                    f"blocks {a.name} and {b.name} overlap in time; the database is damaged"
                )
        self._blocks = live
        self._next_block_id = highest + 1
        self._min_valid = live[-1].meta.maxt + 1 if live else None

        # --- write-ahead log ---
        numbers = []
        for name in fs.listdir(WAL_DIR) if fs.exists(WAL_DIR) else []:
            if name.endswith(".tmp"):
                if not read_only:
                    fs.remove(f"{WAL_DIR}/{name}")
                    info.leftovers_removed.append(f"{WAL_DIR}/{name}")
                continue
            number = wal.parse_segment_name(name)
            if number is not None:
                numbers.append(number)
        numbers.sort()
        scans = [
            wal.scan_segment(fs.read(f"{WAL_DIR}/{wal.segment_name(n)}"), wal.segment_name(n))
            for n in numbers
        ]
        start = 0
        for i, scan in enumerate(scans):
            if scan.is_checkpoint:
                start = i
        for i in range(start):
            # Older than the newest checkpoint: everything in them is either
            # in a block or in the checkpoint.
            if not read_only:
                fs.remove(f"{WAL_DIR}/{scans[i].name}")
                info.leftovers_removed.append(f"{WAL_DIR}/{scans[i].name}")
        last = len(scans) - 1
        for i in range(start, len(scans)):
            scan = scans[i]
            if scan.error is not None:
                path = f"{WAL_DIR}/{scan.name}"
                if i != last or scan.is_checkpoint:
                    # Only the newest segment can end in a half-written
                    # record. Anywhere else this is damage, and replaying
                    # past a hole could bring back half of a history.
                    raise CorruptionError(f"{path}: {scan.error}")
                lost = scan.size - scan.valid_bytes
                info.torn_tail = f"{path}: {scan.error}; dropped the last {lost} bytes"
                if not read_only:
                    if scan.valid_bytes < wal.HEADER_SIZE:
                        fs.remove(path)
                    else:
                        fs.truncate(path, scan.valid_bytes)
                    fs.sync_dir(WAL_DIR)
            info.segments_read += 1
            for series_defs, samples in scan.records:
                info.records += 1
                self._replay(series_defs, samples, f"{WAL_DIR}/{scan.name}")
        for labels in [k for k, s in self._series.items() if s.last_t is None]:
            self._forget(self._series[labels])
        self._by_ref = {s.ref: s for s in self._series.values()}  # drop second numbers
        self._recompute_head_min()
        if not read_only:
            self._wal = wal.WalWriter(
                fs, WAL_DIR, (numbers[-1] if numbers else 0) + 1, self._opts.wal_segment_bytes
            )
            fs.sync_dir(WAL_DIR)
        self.phase = "idle"

    def _replay(
        self, series_defs: list[wal.SeriesDef], samples: list[wal.WalSample], where: str
    ) -> None:
        info = self.recovery
        for ref, labels in series_defs:
            known = self._by_ref.get(ref)
            if known is not None:
                if known.labels != labels:
                    raise CorruptionError(f"{where}: series number {ref} is defined twice")
                continue
            same = self._series.get(labels)
            if same is not None:
                # The same series under a second number. This is legitimate:
                # a series whose samples all moved to a block is forgotten,
                # and gets a new number if it is written again before the
                # log is next trimmed. Both numbers mean this series.
                self._by_ref[ref] = same
                self._next_ref = max(self._next_ref, ref + 1)
                continue
            try:
                if make_labels(labels) != labels:
                    raise ValueError("labels are not in sorted order")
            except ValueError as exc:
                raise CorruptionError(f"{where}: bad series definition ({exc})") from None
            self._register(_Series(ref, labels))
            self._next_ref = max(self._next_ref, ref + 1)
        min_valid = self._min_valid
        by_ref = self._by_ref
        for ref, t, v in samples:
            s = by_ref.get(ref)
            if s is None:
                raise CorruptionError(f"{where}: a sample refers to unknown series number {ref}")
            if (min_valid is not None and t < min_valid) or (
                s.last_t is not None and t <= s.last_t
            ):
                info.samples_skipped += 1
                continue
            self._add(s, t, v)
            info.samples_replayed += 1

    # ------------------------------------------------------------------
    # the head
    # ------------------------------------------------------------------

    def _register(self, s: _Series) -> None:
        self._series[s.labels] = s
        self._by_ref[s.ref] = s
        for pair in s.labels:
            self._postings.setdefault(pair, set()).add(s.labels)

    def _forget(self, s: _Series) -> None:
        del self._series[s.labels]
        self._by_ref.pop(s.ref, None)
        for pair in s.labels:
            members = self._postings[pair]
            members.discard(s.labels)
            if not members:
                del self._postings[pair]

    def _add(self, s: _Series, t: int, v: float) -> None:
        ts = s.ts
        window = t // self.block_range
        if ts:
            delta = t - s.last_t  # type: ignore[operator]
            if (
                len(ts) >= self.max_chunk_samples
                or window != s.window
                or not DOD_MIN <= delta - s.delta <= DOD_MAX
            ):
                self._cut(s)
                ts = s.ts
                s.window = window
                s.delta = 0
            else:
                s.delta = delta
        else:
            s.window = window
            s.delta = 0
        ts.append(t)
        s.vs.append(v)
        s.last_t = t
        s.last_v = v
        if self._head_max is None or t > self._head_max:
            self._head_max = t
        if self._head_min is None or t < self._head_min:
            self._head_min = t

    def _cut(self, s: _Series) -> None:
        """Close the open chunk: compress it and start a new one."""
        ts = s.ts
        if ts:
            s.chunks.append((ts[0], ts[-1], len(ts), encode_chunk(ts, s.vs)))
            s.ts = []
            s.vs = []

    def _recompute_head_min(self) -> None:
        firsts = [t for t in (s.first_time() for s in self._series.values()) if t is not None]
        self._head_min = min(firsts) if firsts else None
        if not firsts:
            self._head_max = None

    def append(self, samples: Iterable[tuple[Labels, int, float]]) -> AppendResult:
        """Write a batch of (labels, timestamp_ms, value) samples.

        The batch is one log record: after a crash it is there in full or not
        at all. Samples that cannot be stored are counted, not raised:

        * out of order: not newer than the series' latest sample
        * duplicate: same timestamp and value as the latest sample (harmless)
        * too old: older than data already written to a block

        Raises ``ValueError`` for input that is simply wrong (a timestamp that
        is not a 64-bit integer, a value that is not a number, bad labels);
        nothing from the batch is written in that case.
        """
        result = AppendResult()
        with self._lock:
            self._check_usable(writing=True)
            min_valid = self._min_valid
            series = self._series
            fresh: dict[Labels, _Series] = {}
            latest: dict[int, tuple[int, float]] = {}
            accepted: list[tuple[_Series, int, float]] = []
            record: list[wal.WalSample] = []
            next_ref = self._next_ref
            for labels, t, v in samples:
                if type(t) is not int or not INT64_MIN <= t <= INT64_MAX:
                    raise ValueError(f"timestamp {t!r} is not a 64-bit integer")
                if type(v) is not float:
                    if type(v) is not int:
                        raise ValueError(f"value {v!r} is not a number")
                    v = float(v)
                s = series.get(labels) or fresh.get(labels)
                if s is None:
                    if make_labels(labels) != labels:
                        raise ValueError("labels must come from make_labels()")
                    s = _Series(next_ref, labels)
                    next_ref += 1
                    fresh[labels] = s
                if min_valid is not None and t < min_valid:
                    result.too_old += 1
                    continue
                seen = latest.get(s.ref)
                last_t, last_v = seen if seen is not None else (s.last_t, s.last_v)
                if last_t is not None and t <= last_t:
                    if t == last_t and _same_value(v, last_v):
                        result.duplicate += 1
                    else:
                        result.out_of_order += 1
                    continue
                latest[s.ref] = (t, v)
                accepted.append((s, t, v))
                record.append((s.ref, t, v))
            if not accepted:
                return result
            new_series = [(s.ref, s.labels) for s in fresh.values() if s.ref in latest]
            frame = wal.encode_record(new_series, record)
            self.phase = "append"
            try:
                self._wal.append(frame)  # type: ignore[union-attr]
                if self._opts.sync and not faults.on("skip-wal-fsync"):
                    self._wal.sync()  # type: ignore[union-attr]
            except OSError as exc:
                self._broken = f"writing the log failed: {exc.strerror or exc}"
                raise ChronoError(f"cannot write to {self._where}: {exc.strerror or exc}") from None
            # The write is durable. From here on it is acknowledged.
            self.counters["wal_bytes"] += len(frame)
            self._next_ref = next_ref
            for s in fresh.values():
                if s.ref in latest:
                    self._register(s)
            add = self._add
            for s, t, v in accepted:
                add(s, t, v)
            result.accepted = len(accepted)
            self.counters["appended"] += len(accepted)
            self._maintain()
            self.phase = "idle"
        return result

    def add(self, metric: str, labels: dict[str, str], t: int, value: float) -> AppendResult:
        """Convenience: write one sample."""
        return self.append([(make_labels({"__name__": metric, **labels}), t, value)])

    # ------------------------------------------------------------------
    # head -> block
    # ------------------------------------------------------------------

    def _maintain(self) -> None:
        """Flush the head if it is long enough, then compact and expire."""
        span = self.block_range + self.block_range // 2
        if self._head_min is None or self._head_max - self._head_min < span:  # type: ignore[operator]
            return
        self._guarded(self._flush_while, span)

    def _guarded(self, fn, *args):  # type: ignore[no-untyped-def]
        try:
            return fn(*args)
        except OSError as exc:
            self._broken = f"{exc.strerror or exc}"
            raise ChronoError(f"cannot write to {self._where}: {exc.strerror or exc}") from None
        except CorruptionError as exc:
            self._broken = str(exc)
            raise

    def _flush_while(self, span: int | None) -> None:
        wrote = False
        while self._head_min is not None and (
            span is None or self._head_max - self._head_min >= span  # type: ignore[operator]
        ):
            boundary = (self._head_min // self.block_range + 1) * self.block_range
            self._flush_before(boundary)
            wrote = True
        if wrote:
            self._checkpoint()
            self.counters["head_flushes"] += 1
            if self._opts.auto_compact:
                self._compact_all()
            self._apply_retention()

    def _flush_before(self, boundary: int) -> None:
        """Write every head sample older than ``boundary`` into one block."""
        self.phase = "flush"
        window_limit = boundary // self.block_range
        taken: list[tuple[Labels, list[HeadChunk]]] = []
        for labels in sorted(self._series):
            s = self._series[labels]
            if s.ts and s.window < window_limit:
                self._cut(s)
            keep = 0
            chunks = s.chunks
            while keep < len(chunks) and chunks[keep][0] < boundary:
                keep += 1
            if keep:
                taken.append((labels, chunks[:keep]))
                s.chunks = chunks[keep:]
        for labels, _ in taken:
            s = self._series[labels]
            if not s.chunks and not s.ts:
                self._forget(s)
        self._recompute_head_min()
        if faults.on("early-wal-truncate"):
            self._checkpoint()
        writer = BlockWriter(self._fs, BLOCKS_DIR, self._next_block_id)
        self._next_block_id += 1
        for labels, chunks in taken:
            writer.add_series(labels, chunks)
        writer.finish(level=0)
        block = Block(self._fs, BLOCKS_DIR, block_name(writer.block_id))
        self._blocks.append(block)
        self._min_valid = block.meta.maxt + 1
        self.counters["blocks_written"] += 1
        for key in [k for k in self._cache if k[0] == "h"]:
            del self._cache[key]

    def _head_samples(self) -> tuple[list[wal.SeriesDef], list[wal.WalSample]]:
        defs = []
        samples: list[wal.WalSample] = []
        for s in self._series.values():
            defs.append((s.ref, s.labels))
            ref = s.ref
            for _mint, _maxt, _count, data in s.chunks:
                ts, vs = decode_chunk(data)
                samples.extend(zip([ref] * len(ts), ts, vs, strict=True))
            samples.extend(zip([ref] * len(s.ts), s.ts, s.vs, strict=True))
        return defs, samples

    def _checkpoint(self) -> None:
        """Replace the log with a snapshot of what is still in the head."""
        fs = self._fs
        self.phase = "checkpoint"
        old = self._wal
        assert old is not None  # noqa: S101 - internal invariant, never user input
        old.sync()
        old.close()
        number = old.number + 1
        defs, samples = self._head_samples()
        wal.write_checkpoint(fs, WAL_DIR, number, defs, samples)
        # Creating the next segment fsyncs the directory, which also makes
        # the checkpoint's rename durable.
        self._wal = wal.WalWriter(fs, WAL_DIR, number + 1, self._opts.wal_segment_bytes)
        removed = False
        for name in fs.listdir(WAL_DIR):
            n = wal.parse_segment_name(name)
            if n is not None and n < number:
                fs.remove(f"{WAL_DIR}/{name}")
                removed = True
        if removed:
            fs.sync_dir(WAL_DIR)

    def flush(self) -> None:
        """Write everything in the head to blocks now (one per block range)."""
        with self._lock:
            self._check_usable(writing=True)
            self._guarded(self._flush_while, None)

    # ------------------------------------------------------------------
    # compaction and retention
    # ------------------------------------------------------------------

    def _delete_block_dir(self, name: str) -> None:
        """Remove a block so that a crash half-way leaves nothing readable."""
        fs = self._fs
        doomed = f"{BLOCKS_DIR}/{name}.del"
        fs.replace(f"{BLOCKS_DIR}/{name}", doomed)
        fs.sync_dir(BLOCKS_DIR)
        fs.rmtree(doomed)

    def _plan(self) -> tuple[int, list[Block]] | None:
        """Pick the next group of blocks to merge, smallest range first.

        Time is cut into windows of block_range * 3, * 9, * 27. A window's
        blocks are merged once no more data can arrive for it.
        """
        if self._min_valid is None:
            return None
        for level in range(1, self._opts.compaction_levels + 1):
            size = self.block_range * 3**level
            groups: dict[int, list[Block]] = {}
            for block in self._blocks:
                window = block.meta.mint // size
                if block.meta.maxt // size == window:
                    groups.setdefault(window, []).append(block)
            for window in sorted(groups):
                group = groups[window]
                if len(group) >= 2 and (window + 1) * size <= self._min_valid:
                    return level, group
        return None

    def _compact_all(self) -> int:
        done = 0
        while True:
            plan = self._plan()
            if plan is None:
                return done
            self._compact(*plan)
            done += 1

    def _compact(self, level: int, group: list[Block]) -> None:
        """Merge blocks into one, re-packing each series into full chunks."""
        self.phase = "compact"
        group = sorted(group, key=lambda b: b.meta.mint)
        writer = BlockWriter(self._fs, BLOCKS_DIR, self._next_block_id)
        self._next_block_id += 1
        try:
            for labels in sorted({k for b in group for k in b.series}):
                ts: list[int] = []
                vs: list[float] = []
                for block in group:
                    for ref in block.series.get(labels, ()):
                        c_ts, c_vs = decode_chunk(block.read_chunk(ref))
                        if len(c_ts) != ref.count or (ts and c_ts[0] <= ts[-1]):
                            raise CorruptionError(
                                f"{block.path}: chunk at byte {ref.offset} does not match its index"
                            )
                        ts.extend(c_ts)
                        vs.extend(c_vs)
                if faults.on("compact-drop-last") and len(ts) > 1:
                    ts.pop()
                    vs.pop()
                writer.add_series(labels, pack_chunks(ts, vs, self.max_chunk_samples))
            meta = writer.finish(level=level, sources=tuple(b.meta.block_id for b in group))
        except BaseException:
            # Leave the half-written directory if the power went out (the
            # simulated disk cannot be written to); otherwise clean up.
            try:
                writer.abort()
            except BaseException:  # noqa: S110
                pass
            raise
        merged = Block(self._fs, BLOCKS_DIR, block_name(meta.block_id))
        gone = {b.meta.block_id for b in group}
        self._blocks = sorted(
            [b for b in self._blocks if b.meta.block_id not in gone] + [merged],
            key=lambda b: b.meta.mint,
        )
        self._cache.clear()
        for block in group:
            block.close()
            self._delete_block_dir(block.name)
        self._fs.sync_dir(BLOCKS_DIR)
        self.counters["compactions"] += 1

    def compact(self) -> int:
        """Run every compaction that is due. Returns how many merges ran."""
        with self._lock:
            self._check_usable(writing=True)
            done = self._guarded(self._compact_all)
            self._guarded(self._apply_retention)
            return done

    def _apply_retention(self) -> int:
        keep_for = self._opts.retention
        if keep_for <= 0 or not self._blocks:
            return 0
        newest = self._blocks[-1].meta.maxt
        if self._head_max is not None and self._head_max > newest:
            newest = self._head_max
        cutoff = newest - keep_for
        # The newest block is never deleted: its end time is what stops the
        # log from replaying samples that are already in a block.
        doomed = [b for b in self._blocks[:-1] if b.meta.maxt < cutoff]
        if not doomed:
            return 0
        self.phase = "retention"
        gone = {b.meta.block_id for b in doomed}
        self._blocks = [b for b in self._blocks if b.meta.block_id not in gone]
        self._cache.clear()
        for block in doomed:
            block.close()
            self._delete_block_dir(block.name)
        self._fs.sync_dir(BLOCKS_DIR)
        self.counters["blocks_deleted_by_retention"] += len(doomed)
        return len(doomed)

    # ------------------------------------------------------------------
    # reading
    # ------------------------------------------------------------------

    def _decoded(self, key: tuple, data_fn) -> tuple[list[int], list[float]]:  # type: ignore[no-untyped-def]
        cache = self._cache
        hit = cache.get(key)
        if hit is not None:
            cache.move_to_end(key)
            self.counters["chunk_cache_hits"] += 1
            return hit
        decoded = decode_chunk(data_fn())
        self.counters["chunks_decoded"] += 1
        limit = self._opts.chunk_cache
        if limit > 0:
            cache[key] = decoded
            if len(cache) > limit:
                cache.popitem(last=False)
        return decoded

    def select(
        self, matchers: list[Matcher], mint: int = INT64_MIN, maxt: int = INT64_MAX
    ) -> list[SeriesData]:
        """Samples with mint <= t <= maxt of every series matching all matchers.

        Returns (labels, timestamps, values) sorted by labels. A series that
        matches but has no samples in the range is left out.
        """
        with self._lock:
            self._check_usable()
            found: dict[Labels, tuple[list[int], list[float]]] = {}
            for block in self._blocks:
                if block.meta.maxt < mint or block.meta.mint > maxt:
                    continue
                for labels in block.select(matchers):
                    for ref in block.series[labels]:
                        if ref.maxt < mint or ref.mint > maxt:
                            continue
                        ts, vs = self._decoded(
                            ("b", block.meta.block_id, ref.offset),
                            lambda block=block, ref=ref: block.read_chunk(ref),
                        )
                        if len(ts) != ref.count or ts[0] != ref.mint or ts[-1] != ref.maxt:
                            raise CorruptionError(
                                f"{block.path}: chunk at byte {ref.offset} does not match its index"
                            )
                        _extend(found, labels, ts, vs, mint, maxt)
            for labels in self._head_select(matchers):
                s = self._series[labels]
                for c_mint, c_maxt, _count, data in s.chunks:
                    if c_maxt < mint or c_mint > maxt:
                        continue
                    ts, vs = self._decoded(("h", s.ref, c_mint), lambda data=data: data)
                    _extend(found, labels, ts, vs, mint, maxt)
                if s.ts and s.ts[-1] >= mint and s.ts[0] <= maxt:
                    _extend(found, labels, s.ts, s.vs, mint, maxt)
            return [(labels, *found[labels]) for labels in sorted(found)]

    def _head_select(self, matchers: list[Matcher]) -> list[Labels]:
        candidates: set[Labels] | None = None
        for m in matchers:
            if m.op == "=" and m.value:
                hit = self._postings.get((m.name, m.value), set())
                candidates = set(hit) if candidates is None else candidates & hit
                if not candidates:
                    return []
        pool = self._series if candidates is None else candidates
        return [labels for labels in pool if labels_match(labels, matchers)]

    def series(self, matchers: list[Matcher] | None = None) -> list[Labels]:
        """Label sets of every stored series that matches."""
        matchers = matchers or []
        with self._lock:
            self._check_usable()
            found = set(self._head_select(matchers))
            for block in self._blocks:
                found.update(block.select(matchers))
            return sorted(found)

    def label_values(self, name: str) -> list[str]:
        with self._lock:
            self._check_usable()
            values = {v for (n, v) in self._postings if n == name}
            for block in self._blocks:
                values.update(v for (n, v) in block.postings if n == name)
            return sorted(values)

    def time_range(self) -> tuple[int, int] | None:
        """(oldest, newest) timestamp stored, or None if empty."""
        with self._lock:
            lows = [b.meta.mint for b in self._blocks]
            highs = [b.meta.maxt for b in self._blocks]
            if self._head_min is not None:
                lows.append(self._head_min)
                highs.append(self._head_max)  # type: ignore[arg-type]
            return (min(lows), max(highs)) if lows else None

    def stats(self) -> dict:
        """Counts and sizes, for ``chronodb stats``."""
        with self._lock:
            self._check_usable()
            fs = self._fs
            head_samples = sum(s.sample_count() for s in self._series.values())
            head_chunk_bytes = sum(len(c[3]) for s in self._series.values() for c in s.chunks)
            wal_bytes = 0
            wal_segments = 0
            if fs.exists(WAL_DIR):
                for name in fs.listdir(WAL_DIR):
                    if wal.parse_segment_name(name) is not None:
                        wal_bytes += fs.size(f"{WAL_DIR}/{name}")
                        wal_segments += 1
            blocks = [
                {
                    "name": b.name,
                    "level": b.meta.level,
                    "min_time": b.meta.mint,
                    "max_time": b.meta.maxt,
                    "series": b.meta.series,
                    "samples": b.meta.samples,
                    "chunks": b.meta.chunks,
                    "chunk_bytes": b.meta.chunk_bytes,
                    "index_bytes": b.meta.index_bytes,
                    "bytes": b.size_bytes,
                }
                for b in self._blocks
            ]
            block_samples = sum(b["samples"] for b in blocks)
            block_bytes = sum(b["bytes"] for b in blocks)
            span = self.time_range()
            return {
                "path": self._where,
                "block_range_ms": self.block_range,
                "max_chunk_samples": self.max_chunk_samples,
                "series": len(self.series()),
                "min_time": span[0] if span else None,
                "max_time": span[1] if span else None,
                "head": {
                    "series": len(self._series),
                    "samples": head_samples,
                    "closed_chunk_bytes": head_chunk_bytes,
                },
                "wal": {"segments": wal_segments, "bytes": wal_bytes},
                "blocks": blocks,
                "block_samples": block_samples,
                "block_bytes": block_bytes,
                "block_bytes_per_sample": (block_bytes / block_samples if block_samples else None),
                "samples": head_samples + block_samples,
                "counters": dict(self.counters),
            }


def _extend(
    found: dict[Labels, tuple[list[int], list[float]]],
    labels: Labels,
    ts: list[int],
    vs: list[float],
    mint: int,
    maxt: int,
) -> None:
    lo = bisect_left(ts, mint) if ts[0] < mint else 0
    hi = bisect_right(ts, maxt) if ts[-1] > maxt else len(ts)
    if lo >= hi:
        return
    entry = found.get(labels)
    if entry is None:
        found[labels] = (ts[lo:hi], vs[lo:hi])
    else:
        entry[0].extend(ts[lo:hi])
        entry[1].extend(vs[lo:hi])


def pack_chunks(ts: list[int], vs: list[float], limit: int) -> list[HeadChunk]:
    """Split one series' samples into chunks of at most ``limit`` samples.

    A chunk also ends early where the gap between samples changes by more
    than the codec's 32-bit field can hold.
    """
    out: list[HeadChunk] = []
    n = len(ts)
    start = 0
    while start < n:
        end = start + 1
        delta_prev = 0
        stop = min(n, start + limit)
        while end < stop:
            delta = ts[end] - ts[end - 1]
            if not DOD_MIN <= delta - delta_prev <= DOD_MAX:
                break
            delta_prev = delta
            end += 1
        out.append(
            (ts[start], ts[end - 1], end - start, encode_chunk(ts[start:end], vs[start:end]))
        )
        start = end
    return out


def _foreign_files(path: str) -> list[str]:
    """Names in ``path`` that a half-finished first open could not have left."""
    foreign = []
    for name in os.listdir(path):
        full = os.path.join(path, name)
        if name in ("LOCK", CONFIG_FILE + ".tmp") and os.path.isfile(full):
            continue
        if name in (WAL_DIR, BLOCKS_DIR) and os.path.isdir(full) and not os.listdir(full):
            continue
        foreign.append(name)
    return foreign


def _check_options(o: Options) -> None:
    if o.block_range is not None and o.block_range < 2:
        raise UsageError("block range must be at least 2 milliseconds")
    if o.max_chunk_samples is not None and not 1 <= o.max_chunk_samples <= 0xFFFF:
        raise UsageError("chunk size must be between 1 and 65535 samples")
    if o.retention < 0:
        raise UsageError("retention cannot be negative")
    if o.wal_segment_bytes < 1024:
        raise UsageError("log segment size must be at least 1024 bytes")
    if not 0 <= o.compaction_levels <= 8:
        raise UsageError("compaction levels must be between 0 and 8")
    if o.chunk_cache < 0:
        raise UsageError("chunk cache size cannot be negative")
