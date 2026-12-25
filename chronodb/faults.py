"""Planted bugs.

A test harness that never fails proves nothing. Each name below switches on
one deliberate bug somewhere in the engine. The harnesses (codec property
check, crash-recovery harness, differential query tester) are run with each
bug switched on, and must report a failure. Nothing here is reachable from
the documented command line; the hidden ``--bug`` flag sets it.
"""

from __future__ import annotations

from collections.abc import Iterator
from contextlib import contextmanager

KNOWN: dict[str, str] = {
    "dod-boundary": "codec: the 7-bit timestamp bucket accepts -64, which it cannot store",
    "xor-window": "codec: reuses the previous bit window without checking trailing zeros",
    "skip-wal-fsync": "storage: acknowledges a write without fsyncing the write-ahead log",
    "early-wal-truncate": "storage: truncates the log before the new block is durable",
    "compact-drop-last": "storage: compaction drops the last sample of a merged series",
    "window-closed-left": "query: range windows include the sample exactly at the left edge",
    "rate-ignore-reset": "query: rate() does not notice counter resets",
    "stale-lookback": "query: an instant selector ignores the lookback limit",
}

ACTIVE: set[str] = set()


def on(name: str) -> bool:
    return name in ACTIVE


def activate(name: str | None) -> None:
    """Switch exactly one bug on (or all off with ``None``)."""
    ACTIVE.clear()
    if name is None or name == "none":
        return
    if name not in KNOWN:
        raise ValueError(f"unknown planted bug {name!r}; known: {', '.join(sorted(KNOWN))}")
    ACTIVE.add(name)


@contextmanager
def planted(name: str | None) -> Iterator[None]:
    before = set(ACTIVE)
    activate(name)
    try:
        yield
    finally:
        ACTIVE.clear()
        ACTIVE.update(before)
