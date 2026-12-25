"""Immutable on-disk blocks.

A block is a directory holding the samples of one time range:

    blocks/b0000000007/
        chunks     the compressed chunks, each with its own CRC-32
        index      which series exist, where their chunks are, and for every
                   label=value pair the list of series that carry it
        meta.json  time range, counts, compaction level and parent blocks

A block is written into ``<name>.tmp``, every file is fsynced, and then the
directory is renamed into place. A block that is visible is complete; a
``.tmp`` directory left by a crash is deleted when the database opens.
Blocks are never modified. Compaction writes a new block and deletes the
ones it replaces.

index layout (big-endian), all under one trailing CRC-32:

    8s magic, u32 version
    u32 symbol count;   each: u16 length + UTF-8 bytes (sorted, unique)
    u32 series count;   each: u16 label count, (u32 name sym, u32 value sym)...
                              u32 chunk count,
                              (i64 min time, i64 max time, u64 offset,
                               u32 length, u16 sample count)...
    u32 postings count; each: u32 name sym, u32 value sym, u32 n, u32 series number...
    u32 CRC-32 of everything above
"""

from __future__ import annotations

import json
import struct
import zlib
from dataclasses import dataclass

from chronodb.errors import CorruptionError
from chronodb.fs import FileSystem, ReadableFile, WritableFile
from chronodb.labels import Labels, Matcher, labels_match

CHUNKS_MAGIC = b"CHRONCHK"
INDEX_MAGIC = b"CHRONIDX"
VERSION = 1
FILE_HEADER = struct.Struct(">8sI")
CHUNK_FRAME = struct.Struct(">II")
CHUNK_META = struct.Struct(">qqQIH")
MAX_META_BYTES = 1024 * 1024

# (min time, max time, sample count, compressed bytes)
HeadChunk = tuple[int, int, int, bytes]


def block_name(block_id: int) -> str:
    return f"b{block_id:010d}"


def parse_block_name(name: str) -> int | None:
    if len(name) == 11 and name[0] == "b" and name[1:].isdigit():
        return int(name[1:])
    return None


@dataclass(frozen=True, slots=True)
class ChunkRef:
    mint: int
    maxt: int
    offset: int
    length: int
    count: int


@dataclass(frozen=True)
class BlockMeta:
    block_id: int
    mint: int
    maxt: int
    series: int
    samples: int
    chunks: int
    level: int
    sources: tuple[int, ...]
    chunk_bytes: int
    index_bytes: int

    def to_json(self) -> bytes:
        doc = {
            "version": VERSION,
            "id": self.block_id,
            "min_time": self.mint,
            "max_time": self.maxt,
            "series": self.series,
            "samples": self.samples,
            "chunks": self.chunks,
            "level": self.level,
            "sources": list(self.sources),
            "chunk_bytes": self.chunk_bytes,
            "index_bytes": self.index_bytes,
        }
        return (json.dumps(doc, indent=2) + "\n").encode("utf-8")

    @classmethod
    def from_json(cls, raw: bytes, where: str) -> BlockMeta:
        try:
            doc = json.loads(raw.decode("utf-8"))
            if doc["version"] != VERSION:
                raise CorruptionError(f"{where}: unsupported block version {doc['version']}")
            ints = [
                doc[k]
                for k in (
                    "id",
                    "min_time",
                    "max_time",
                    "series",
                    "samples",
                    "chunks",
                    "level",
                    "chunk_bytes",
                    "index_bytes",
                )
            ]
            sources = doc["sources"]
            if not all(type(x) is int for x in [*ints, *sources]):
                raise TypeError("expected whole numbers")
            return cls(*ints[:7], tuple(sources), ints[7], ints[8])
        except (ValueError, KeyError, TypeError) as exc:
            raise CorruptionError(f"{where}: not a valid block description ({exc})") from None


class BlockWriter:
    """Writes one block. Series must be added in sorted label order."""

    def __init__(self, fs: FileSystem, blocks_dir: str, block_id: int) -> None:
        self._fs = fs
        self._blocks_dir = blocks_dir
        self.block_id = block_id
        self._final = f"{blocks_dir}/{block_name(block_id)}"
        self._tmp = self._final + ".tmp"
        if fs.exists(self._tmp):
            fs.rmtree(self._tmp)
        fs.mkdir(self._tmp)
        self._chunks: WritableFile | None = fs.create(f"{self._tmp}/chunks")
        self._chunks.write(FILE_HEADER.pack(CHUNKS_MAGIC, VERSION))
        self._offset = FILE_HEADER.size
        self._series: list[tuple[Labels, list[ChunkRef]]] = []
        self._last: Labels | None = None
        self._samples = 0
        self._n_chunks = 0
        self._mint: int | None = None
        self._maxt: int | None = None

    def add_series(self, labels: Labels, chunks: list[HeadChunk]) -> None:
        if not chunks:
            return
        if self._last is not None and labels <= self._last:
            raise ValueError("series must be added in sorted order, once each")
        self._last = labels
        refs = []
        buf = []
        for mint, maxt, count, data in chunks:
            buf.append(CHUNK_FRAME.pack(len(data), zlib.crc32(data)))
            buf.append(data)
            refs.append(ChunkRef(mint, maxt, self._offset, len(data), count))
            self._offset += CHUNK_FRAME.size + len(data)
            self._samples += count
        self._chunks.write(b"".join(buf))  # type: ignore[union-attr]
        self._n_chunks += len(refs)
        first, last = refs[0].mint, refs[-1].maxt
        self._mint = first if self._mint is None else min(self._mint, first)
        self._maxt = last if self._maxt is None else max(self._maxt, last)
        self._series.append((labels, refs))

    @property
    def empty(self) -> bool:
        return not self._series

    def abort(self) -> None:
        if self._chunks is not None:
            self._chunks.close()
            self._chunks = None
        if self._fs.exists(self._tmp):
            self._fs.rmtree(self._tmp)

    def finish(self, level: int = 0, sources: tuple[int, ...] = ()) -> BlockMeta:
        """Write the index and metadata, fsync everything, rename into place."""
        if self._chunks is None or self._mint is None or self._maxt is None:
            raise ValueError("cannot finish an empty block")
        fs = self._fs
        self._chunks.sync()
        self._chunks.close()
        self._chunks = None
        index = encode_index(self._series)
        f = fs.create(f"{self._tmp}/index")
        try:
            f.write(index)
            f.sync()
        finally:
            f.close()
        meta = BlockMeta(
            block_id=self.block_id,
            mint=self._mint,
            maxt=self._maxt,
            series=len(self._series),
            samples=self._samples,
            chunks=self._n_chunks,
            level=level,
            sources=tuple(sources),
            chunk_bytes=self._offset,
            index_bytes=len(index),
        )
        f = fs.create(f"{self._tmp}/meta.json")
        try:
            f.write(meta.to_json())
            f.sync()
        finally:
            f.close()
        fs.sync_dir(self._tmp)
        fs.replace(self._tmp, self._final)
        fs.sync_dir(self._blocks_dir)
        return meta


def encode_index(series: list[tuple[Labels, list[ChunkRef]]]) -> bytes:
    symbols = sorted({text for labels, _ in series for pair in labels for text in pair})
    sym = {text: i for i, text in enumerate(symbols)}
    parts = [FILE_HEADER.pack(INDEX_MAGIC, VERSION), struct.pack(">I", len(symbols))]
    for text in symbols:
        raw = text.encode("utf-8")
        parts.append(struct.pack(">H", len(raw)))
        parts.append(raw)
    postings: dict[tuple[int, int], list[int]] = {}
    parts.append(struct.pack(">I", len(series)))
    for number, (labels, refs) in enumerate(series):
        parts.append(struct.pack(">H", len(labels)))
        for name, value in labels:
            pair = (sym[name], sym[value])
            parts.append(struct.pack(">II", *pair))
            postings.setdefault(pair, []).append(number)
        parts.append(struct.pack(">I", len(refs)))
        for r in refs:
            parts.append(CHUNK_META.pack(r.mint, r.maxt, r.offset, r.length, r.count))
    parts.append(struct.pack(">I", len(postings)))
    for (name_sym, value_sym), numbers in sorted(postings.items()):
        parts.append(
            struct.pack(f">III{len(numbers)}I", name_sym, value_sym, len(numbers), *numbers)
        )
    body = b"".join(parts)
    return body + struct.pack(">I", zlib.crc32(body))


def decode_index(
    data: bytes, where: str
) -> tuple[list[tuple[Labels, list[ChunkRef]]], dict[tuple[str, str], list[int]]]:
    """Parse an index file. Returns (series, postings)."""
    if len(data) < FILE_HEADER.size + 4:
        raise CorruptionError(f"{where}: index is cut short ({len(data)} bytes)")
    body = data[:-4]
    (crc,) = struct.unpack_from(">I", data, len(data) - 4)
    if zlib.crc32(body) != crc:
        raise CorruptionError(f"{where}: index fails its checksum")
    magic, version = FILE_HEADER.unpack_from(body, 0)
    if magic != INDEX_MAGIC or version != VERSION:
        raise CorruptionError(f"{where}: not a version-{VERSION} index file")
    try:
        pos = FILE_HEADER.size
        (n_symbols,) = struct.unpack_from(">I", body, pos)
        pos += 4
        symbols = []
        for _ in range(n_symbols):
            (size,) = struct.unpack_from(">H", body, pos)
            pos += 2
            symbols.append(body[pos : pos + size].decode("utf-8"))
            pos += size
        (n_series,) = struct.unpack_from(">I", body, pos)
        pos += 4
        series: list[tuple[Labels, list[ChunkRef]]] = []
        for _ in range(n_series):
            (n_labels,) = struct.unpack_from(">H", body, pos)
            pos += 2
            ids = struct.unpack_from(f">{2 * n_labels}I", body, pos)
            pos += 8 * n_labels
            labels = tuple((symbols[ids[i]], symbols[ids[i + 1]]) for i in range(0, len(ids), 2))
            (n_chunks,) = struct.unpack_from(">I", body, pos)
            pos += 4
            refs = []
            for _ in range(n_chunks):
                mint, maxt, offset, length, count = CHUNK_META.unpack_from(body, pos)
                pos += CHUNK_META.size
                refs.append(ChunkRef(mint, maxt, offset, length, count))
            series.append((labels, refs))
        (n_postings,) = struct.unpack_from(">I", body, pos)
        pos += 4
        postings: dict[tuple[str, str], list[int]] = {}
        for _ in range(n_postings):
            name_sym, value_sym, n = struct.unpack_from(">III", body, pos)
            pos += 12
            numbers = list(struct.unpack_from(f">{n}I", body, pos))
            pos += 4 * n
            if numbers and max(numbers) >= n_series:
                raise IndexError("posting names a series that does not exist")
            postings[(symbols[name_sym], symbols[value_sym])] = numbers
        if pos != len(body):
            raise IndexError("unexpected bytes at the end")
    except (struct.error, IndexError, UnicodeDecodeError) as exc:
        raise CorruptionError(
            f"{where}: index has a good checksum but bad contents ({exc})"
        ) from None
    return series, postings


class Block:
    """An open, read-only block."""

    def __init__(self, fs: FileSystem, blocks_dir: str, name: str) -> None:
        self._fs = fs
        self.name = name
        self.path = f"{blocks_dir}/{name}"
        where = self.path
        for part in ("meta.json", "index", "chunks"):
            if not fs.exists(f"{where}/{part}"):
                raise CorruptionError(f"{where}: the {part} file is missing")
        if fs.size(f"{where}/meta.json") > MAX_META_BYTES:
            raise CorruptionError(f"{where}: meta.json is implausibly large")
        self.meta = BlockMeta.from_json(fs.read(f"{where}/meta.json"), where)
        if block_name(self.meta.block_id) != name:
            raise CorruptionError(f"{where}: meta.json describes block {self.meta.block_id}")
        series, postings = decode_index(fs.read(f"{where}/index"), where)
        self.series_list = series
        self.series: dict[Labels, list[ChunkRef]] = dict(series)
        self.postings = postings
        self._chunks: ReadableFile | None = None
        for part, claimed in (("chunks", self.meta.chunk_bytes), ("index", self.meta.index_bytes)):
            actual = fs.size(f"{where}/{part}")
            if actual != claimed:
                raise CorruptionError(
                    f"{where}: the {part} file is {actual} bytes, meta.json says {claimed}"
                )
        reader = fs.open_read(f"{where}/chunks")
        try:
            header = reader.read_at(0, FILE_HEADER.size)
        finally:
            reader.close()
        if header != FILE_HEADER.pack(CHUNKS_MAGIC, VERSION):
            raise CorruptionError(f"{where}: not a version-{VERSION} chunks file")
        self.size_bytes = (
            fs.size(f"{where}/chunks") + fs.size(f"{where}/index") + fs.size(f"{where}/meta.json")
        )

    def select(self, matchers: list[Matcher]) -> list[Labels]:
        """Series in this block that satisfy every matcher."""
        candidates: set[int] | None = None
        for m in matchers:
            if m.op == "=" and m.value:
                hit = set(self.postings.get((m.name, m.value), ()))
                candidates = hit if candidates is None else candidates & hit
                if not candidates:
                    return []
        if candidates is None:
            pool = [labels for labels, _ in self.series_list]
        else:
            pool = [self.series_list[i][0] for i in sorted(candidates)]
        return [labels for labels in pool if labels_match(labels, matchers)]

    def read_chunk(self, ref: ChunkRef) -> bytes:
        """Read one chunk and verify its checksum."""
        if self._chunks is None:
            self._chunks = self._fs.open_read(f"{self.path}/chunks")
        raw = self._chunks.read_at(ref.offset, CHUNK_FRAME.size + ref.length)
        if len(raw) != CHUNK_FRAME.size + ref.length:
            raise CorruptionError(f"{self.path}/chunks: chunk at byte {ref.offset} is cut short")
        length, crc = CHUNK_FRAME.unpack_from(raw, 0)
        data = raw[CHUNK_FRAME.size :]
        if length != ref.length or zlib.crc32(data) != crc:
            raise CorruptionError(
                f"{self.path}/chunks: chunk at byte {ref.offset} fails its checksum"
            )
        return data

    def close(self) -> None:
        if self._chunks is not None:
            self._chunks.close()
            self._chunks = None
