"""The file layer.

The storage engine never calls the operating system directly. It only uses
the small ``FileSystem`` interface below, which has two implementations:

* ``OsFileSystem``: the real disk.
* ``MemFileSystem``: a disk in memory that can lose power. It remembers, for
  every file, which bytes have been fsynced, and for every directory, which
  names have been made durable with a directory fsync. ``crash()`` throws
  away some or all of what was not yet durable, the way a real power cut can.

Because the engine cannot tell the two apart, the crash-recovery harness
tests the real engine code, not a model of it.

All paths are relative, use ``/`` and name files the engine created itself.
"""

from __future__ import annotations

import os
import random
import shutil
import sys
from typing import Protocol

from chronodb.errors import ChronoError, LockedError


class PowerCut(BaseException):
    """Raised by ``MemFileSystem`` when the simulated power goes out.

    It derives from ``BaseException`` so that no ``except Exception`` in the
    engine can swallow it by accident.
    """


class WritableFile(Protocol):
    def write(self, data: bytes) -> None: ...
    def sync(self) -> None: ...
    def close(self) -> None: ...


class ReadableFile(Protocol):
    def read_at(self, offset: int, length: int) -> bytes: ...
    def close(self) -> None: ...


class FileSystem(Protocol):
    def mkdir(self, path: str) -> None: ...
    def listdir(self, path: str) -> list[str]: ...
    def exists(self, path: str) -> bool: ...
    def create(self, path: str) -> WritableFile: ...
    def read(self, path: str) -> bytes: ...
    def open_read(self, path: str) -> ReadableFile: ...
    def size(self, path: str) -> int: ...
    def replace(self, src: str, dst: str) -> None: ...
    def remove(self, path: str) -> None: ...
    def rmtree(self, path: str) -> None: ...
    def truncate(self, path: str, size: int) -> None: ...
    def sync_dir(self, path: str) -> None: ...
    def lock(self) -> None: ...
    def unlock(self) -> None: ...


# --------------------------------------------------------------------------
# The real disk
# --------------------------------------------------------------------------


class _OsWritable:
    def __init__(self, path: str) -> None:
        # Unbuffered: every write() is one system call, so nothing sits in a
        # Python buffer where a crash of this process could lose it.
        self._f = open(path, "wb", buffering=0)  # noqa: SIM115

    def write(self, data: bytes) -> None:
        view = memoryview(data)
        while view:
            done = self._f.write(view)
            view = view[done:]

    def sync(self) -> None:
        os.fsync(self._f.fileno())

    def close(self) -> None:
        self._f.close()


class _OsReadable:
    def __init__(self, path: str) -> None:
        self._f = open(path, "rb")  # noqa: SIM115

    def read_at(self, offset: int, length: int) -> bytes:
        self._f.seek(offset)
        return self._f.read(length)

    def close(self) -> None:
        self._f.close()


class OsFileSystem:
    """Files under one root directory on the real disk."""

    def __init__(self, root: str) -> None:
        self.root = os.path.abspath(root)
        self._lock_file = None

    def _p(self, path: str) -> str:
        return os.path.join(self.root, *path.split("/")) if path else self.root

    def mkdir(self, path: str) -> None:
        os.makedirs(self._p(path), exist_ok=True)

    def listdir(self, path: str) -> list[str]:
        return sorted(os.listdir(self._p(path)))

    def exists(self, path: str) -> bool:
        return os.path.exists(self._p(path))

    def create(self, path: str) -> WritableFile:
        return _OsWritable(self._p(path))

    def read(self, path: str) -> bytes:
        with open(self._p(path), "rb") as f:
            return f.read()

    def open_read(self, path: str) -> ReadableFile:
        return _OsReadable(self._p(path))

    def size(self, path: str) -> int:
        return os.path.getsize(self._p(path))

    def replace(self, src: str, dst: str) -> None:
        os.replace(self._p(src), self._p(dst))

    def remove(self, path: str) -> None:
        os.remove(self._p(path))

    def rmtree(self, path: str) -> None:
        shutil.rmtree(self._p(path))

    def truncate(self, path: str, size: int) -> None:
        with open(self._p(path), "r+b") as f:
            f.truncate(size)
            f.flush()
            os.fsync(f.fileno())

    def sync_dir(self, path: str) -> None:
        if sys.platform == "win32":
            return  # Windows cannot fsync a directory; NTFS journals renames itself.
        fd = os.open(self._p(path), os.O_RDONLY)
        try:
            os.fsync(fd)
        finally:
            os.close(fd)

    def lock(self) -> None:
        """Take an exclusive lock on the directory for this process."""
        path = self._p("LOCK")
        f = open(path, "a+b")  # noqa: SIM115
        try:
            if sys.platform == "win32":
                import msvcrt

                f.seek(0)
                msvcrt.locking(f.fileno(), msvcrt.LK_NBLCK, 1)
            else:
                import fcntl

                fcntl.flock(f.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
        except OSError:
            f.close()
            raise LockedError(
                f"{self.root} is in use by another process (could not lock {path})"
            ) from None
        self._lock_file = f

    def unlock(self) -> None:
        f = self._lock_file
        if f is None:
            return
        self._lock_file = None
        try:
            if sys.platform == "win32":
                import msvcrt

                f.seek(0)
                msvcrt.locking(f.fileno(), msvcrt.LK_UNLCK, 1)
            else:
                import fcntl

                fcntl.flock(f.fileno(), fcntl.LOCK_UN)
        except OSError:
            pass
        finally:
            f.close()


# --------------------------------------------------------------------------
# The simulated disk
# --------------------------------------------------------------------------


class _File:
    __slots__ = ("data", "durable")

    def __init__(self) -> None:
        self.data = bytearray()  # what a reader sees now
        self.durable = b""  # what the last fsync made safe


class _Dir:
    __slots__ = ("entries", "durable", "log")

    def __init__(self) -> None:
        self.entries: dict[str, _File | _Dir] = {}  # what a reader sees now
        self.durable: dict[str, _File | _Dir] = {}  # as of the last directory fsync
        self.log: list[tuple[str, _File | _Dir | None]] = []  # changes since then


class _MemWritable:
    def __init__(self, fs: MemFileSystem, node: _File) -> None:
        self._fs = fs
        self._node = node
        self._open = True

    def write(self, data: bytes) -> None:
        if self._fs._tick():
            # Power fails part-way through this write.
            keep = self._fs._rng.randrange(len(data) + 1)
            self._node.data += data[:keep]
            raise PowerCut
        self._node.data += data

    def sync(self) -> None:
        if self._fs._tick():
            raise PowerCut
        self._node.durable = bytes(self._node.data)

    def close(self) -> None:
        self._open = False


class _MemReadable:
    def __init__(self, node: _File) -> None:
        self._node = node

    def read_at(self, offset: int, length: int) -> bytes:
        return bytes(self._node.data[offset : offset + length])

    def close(self) -> None:
        pass


class MemFileSystem:
    """An in-memory disk with fsync semantics and simulated power cuts.

    What is modelled:

    * Bytes written to a file are durable only after ``sync()`` on that file.
    * A new name, a rename or a removal is durable only after ``sync_dir()``
      on its directory. A file whose bytes are fsynced but whose name is not
      disappears in a crash.
    * In a crash, un-synced bytes at the end of a file may survive in full, in
      part, or not at all, and the last few surviving bytes may be garbage.
      Un-synced directory changes survive as a prefix: the first k of them,
      for a random k.

    ``crash_at = n`` makes the n-th mutating operation from now raise
    ``PowerCut`` instead of completing.
    """

    def __init__(self, seed: int = 0) -> None:
        self._root = _Dir()
        self._rng = random.Random(seed)
        self.ops = 0
        self.crash_at: int | None = None
        self.locked = False
        self.crashes = 0
        self._dead = False

    # -- helpers -----------------------------------------------------------

    def _tick(self) -> bool:
        """Count one mutating operation. True means: the power fails now."""
        if self._dead:
            raise PowerCut  # the power is already out; nothing more reaches the disk
        self.ops += 1
        if self.crash_at is not None and self.ops >= self.crash_at:
            self.crash_at = None
            self._dead = True
            return True
        return False

    def _walk(self, path: str) -> _File | _Dir | None:
        node: _File | _Dir | None = self._root
        if path:
            for part in path.split("/"):
                if not isinstance(node, _Dir):
                    return None
                node = node.entries.get(part)
        return node

    def _parent(self, path: str) -> tuple[_Dir, str]:
        head, _, name = path.rpartition("/")
        parent = self._walk(head)
        if not isinstance(parent, _Dir):
            raise FileNotFoundError(f"no such directory: {head!r}")
        return parent, name

    def _file(self, path: str) -> _File:
        node = self._walk(path)
        if not isinstance(node, _File):
            raise FileNotFoundError(f"no such file: {path!r}")
        return node

    # -- the FileSystem interface -------------------------------------------

    def mkdir(self, path: str) -> None:
        if not path:
            return
        done = ""
        for part in path.split("/"):
            done = f"{done}/{part}" if done else part
            if self._walk(done) is None:
                parent, name = self._parent(done)
                if self._tick():
                    raise PowerCut
                node = _Dir()
                parent.entries[name] = node
                parent.log.append((name, node))

    def listdir(self, path: str) -> list[str]:
        node = self._walk(path)
        if not isinstance(node, _Dir):
            raise FileNotFoundError(f"no such directory: {path!r}")
        return sorted(node.entries)

    def exists(self, path: str) -> bool:
        return self._walk(path) is not None

    def create(self, path: str) -> WritableFile:
        parent, name = self._parent(path)
        if self._tick():
            raise PowerCut
        node = _File()
        parent.entries[name] = node
        parent.log.append((name, node))
        return _MemWritable(self, node)

    def read(self, path: str) -> bytes:
        return bytes(self._file(path).data)

    def open_read(self, path: str) -> ReadableFile:
        return _MemReadable(self._file(path))

    def size(self, path: str) -> int:
        return len(self._file(path).data)

    def replace(self, src: str, dst: str) -> None:
        src_parent, src_name = self._parent(src)
        dst_parent, dst_name = self._parent(dst)
        if src_parent is not dst_parent:
            raise ChronoError("the simulated disk only renames within one directory")
        if src_name not in src_parent.entries:
            raise FileNotFoundError(f"no such file: {src!r}")
        if self._tick():
            raise PowerCut
        node = src_parent.entries.pop(src_name)
        src_parent.entries[dst_name] = node
        # One atomic step: both halves happen or neither does.
        src_parent.log.append((f"{src_name}\x00{dst_name}", node))

    def remove(self, path: str) -> None:
        parent, name = self._parent(path)
        if name not in parent.entries:
            raise FileNotFoundError(f"no such file: {path!r}")
        if self._tick():
            raise PowerCut
        del parent.entries[name]
        parent.log.append((name, None))

    def rmtree(self, path: str) -> None:
        node = self._walk(path)
        if not isinstance(node, _Dir):
            raise FileNotFoundError(f"no such directory: {path!r}")
        for name in sorted(node.entries):
            child = f"{path}/{name}"
            if isinstance(node.entries[name], _Dir):
                self.rmtree(child)
            else:
                self.remove(child)
        self.remove(path)

    def truncate(self, path: str, size: int) -> None:
        node = self._file(path)
        if self._tick():
            raise PowerCut
        del node.data[size:]
        node.durable = bytes(node.data)

    def sync_dir(self, path: str) -> None:
        node = self._walk(path)
        if not isinstance(node, _Dir):
            raise FileNotFoundError(f"no such directory: {path!r}")
        if self._tick():
            raise PowerCut
        node.durable = dict(node.entries)
        node.log.clear()

    def lock(self) -> None:
        if self.locked:
            raise LockedError("the simulated disk is in use by another database object")
        self.locked = True

    def unlock(self) -> None:
        self.locked = False

    # -- the power cut --------------------------------------------------------

    def crash(self) -> None:
        """Lose power: keep what was durable, and a random part of the rest."""
        rng = self._rng
        self.crashes += 1
        self.crash_at = None
        self.locked = False
        self._dead = False

        def settle(d: _Dir) -> None:
            names = dict(d.durable)
            roll = rng.random()
            if roll < 0.4:
                keep = 0
            elif roll < 0.7:
                keep = len(d.log)
            else:
                keep = rng.randrange(len(d.log) + 1)
            for key, node in d.log[:keep]:
                if "\x00" in key:
                    old, new = key.split("\x00")
                    names.pop(old, None)
                    names[new] = node  # type: ignore[assignment]
                elif node is None:
                    names.pop(key, None)
                else:
                    names[key] = node
            d.entries = names
            d.durable = dict(names)
            d.log = []
            for child in names.values():
                if isinstance(child, _Dir):
                    settle(child)
                else:
                    self._settle_file(child)

        settle(self._root)

    def _settle_file(self, f: _File) -> None:
        rng = self._rng
        durable = f.durable
        data = bytes(f.data)
        if len(data) > len(durable) and data.startswith(durable):
            tail = data[len(durable) :]
            roll = rng.random()
            if roll < 0.4:
                tail = b""
            elif roll >= 0.7:
                tail = tail[: rng.randrange(len(tail) + 1)]
                if tail and rng.random() < 0.5:
                    # A torn sector: the last bytes that made it are garbage.
                    junk = min(len(tail), rng.randrange(1, 17))
                    tail = tail[:-junk] + rng.randbytes(junk)
            data = durable + tail
        else:
            data = durable
        f.data = bytearray(data)
        f.durable = data

    # -- test helpers -----------------------------------------------------------

    def flip_byte(self, path: str, offset: int, mask: int = 0xFF) -> None:
        """Damage one byte of a file in place (bit rot), durably."""
        node = self._file(path)
        node.data[offset] ^= mask
        node.durable = bytes(node.data)

    def tree(self, path: str = "") -> list[str]:
        """Every file path under ``path``, for assertions in tests."""
        out: list[str] = []
        node = self._walk(path)
        if isinstance(node, _Dir):
            for name in sorted(node.entries):
                child = f"{path}/{name}" if path else name
                if isinstance(node.entries[name], _Dir):
                    out.extend(self.tree(child))
                else:
                    out.append(child)
        return out
