"""Durations and timestamps. The database stores integer milliseconds."""

from __future__ import annotations

import re
from datetime import UTC, datetime

_UNITS = {
    "ms": 1,
    "s": 1000,
    "m": 60_000,
    "h": 3_600_000,
    "d": 86_400_000,
    "w": 7 * 86_400_000,
    "y": 365 * 86_400_000,
}
_ORDER = ["y", "w", "d", "h", "m", "s", "ms"]
_PART = re.compile(r"(\d+)(ms|s|m|h|d|w|y)")
_LIMIT = 1 << 62


def parse_duration(text: str) -> int:
    """``"5m"``, ``"1h30m"``, ``"250ms"`` -> milliseconds. Raises ``ValueError``.

    Units must go from longest to shortest and each may be used once, the
    rule Prometheus uses. Zero is rejected: no caller has a use for it.
    """
    text = text.strip()
    pos = 0
    total = 0
    last_rank = -1
    while pos < len(text):
        m = _PART.match(text, pos)
        if m is None:
            break
        rank = _ORDER.index(m.group(2))
        if rank <= last_rank:
            raise ValueError(f"bad duration {text!r}: units must go from longest to shortest")
        last_rank = rank
        total += int(m.group(1)) * _UNITS[m.group(2)]
        pos = m.end()
    if pos != len(text) or last_rank < 0:
        raise ValueError(f"bad duration {text!r}: expected something like 30s, 5m, 1h30m or 7d")
    if total <= 0:
        raise ValueError(f"bad duration {text!r}: must be more than zero")
    if total > _LIMIT:
        raise ValueError(f"bad duration {text!r}: too long")
    return total


def format_duration(ms: int) -> str:
    if ms <= 0:
        return "0ms"
    parts = []
    for unit in _ORDER:
        size = _UNITS[unit]
        if ms >= size:
            parts.append(f"{ms // size}{unit}")
            ms %= size
    return "".join(parts)


def parse_time(text: str) -> int:
    """An integer (milliseconds since 1970 UTC) or an ISO-8601 time -> ms."""
    text = text.strip()
    if re.fullmatch(r"[+-]?\d+", text):
        value = int(text)
        if abs(value) > _LIMIT:
            raise ValueError(f"bad time {text!r}: out of range")
        return value
    try:
        iso = text[:-1] + "+00:00" if text.endswith(("Z", "z")) else text
        when = datetime.fromisoformat(iso)
    except ValueError:
        raise ValueError(
            f"bad time {text!r}: expected milliseconds since 1970 or a time "
            "like 2014-07-01T00:00:00Z"
        ) from None
    if when.tzinfo is None:
        when = when.replace(tzinfo=UTC)
    delta = when - datetime(1970, 1, 1, tzinfo=UTC)
    return (delta.days * 86_400 + delta.seconds) * 1000 + delta.microseconds // 1000


def format_time(ms: int) -> str:
    """Milliseconds -> ``2014-07-01T00:00:00Z`` (or the raw number if out of range)."""
    try:
        when = datetime.fromtimestamp(ms // 1000, tz=UTC)
    except (OverflowError, OSError, ValueError):
        return str(ms)
    text = when.strftime("%Y-%m-%dT%H:%M:%S")
    frac = ms % 1000
    if frac:
        text += f".{frac:03d}"
    return text + "Z"
