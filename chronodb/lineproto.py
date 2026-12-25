"""Line protocol parser.

One line is one point in time:

    measurement,tag=value,tag=value field=1.5,other=2i 1465839830100400200

That is the InfluxDB line protocol. Each numeric field becomes one series:
the series name is ``measurement_field`` (just ``measurement`` when the field
is called ``value``), and the tags become its labels.

Supported: floats, integers (``12i``), unsigned integers (``12u``), booleans
(stored as 1.0 / 0.0), backslash escapes, ``#`` comments, blank lines, CRLF.
Not supported: string fields. A database of floats has nowhere to put them,
so a line with a string field is rejected rather than half-stored.
"""

from __future__ import annotations

import math

from chronodb.errors import LineProtocolError
from chronodb.labels import METRIC, Labels, make_labels

PRECISIONS = {"ns": 1_000_000, "us": 1000, "ms": 1, "s": 0}
MAX_LINE_BYTES = 64 * 1024
_INT64 = 1 << 63
_TRUE = {"t", "T", "true", "True", "TRUE"}
_FALSE = {"f", "F", "false", "False", "FALSE"}

Sample = tuple[Labels, int, float]

# Validated label sets seen recently, so a file with a million lines for the
# same few series validates each series once.
_LABELS: dict[tuple, Labels] = {}
_LABELS_LIMIT = 50_000


def _split(text: str, sep: str, *, quotes: bool = False) -> list[str]:
    """Split on ``sep`` where it is not escaped by a backslash (or quoted)."""
    if "\\" not in text and not (quotes and '"' in text):
        return text.split(sep)  # the common case: nothing escaped
    parts = []
    start = 0
    i = 0
    n = len(text)
    in_quotes = False
    while i < n:
        ch = text[i]
        if ch == "\\" and i + 1 < n:
            i += 2
            continue
        if quotes and ch == '"':
            in_quotes = not in_quotes
        elif ch == sep and not in_quotes:
            parts.append(text[start:i])
            start = i + 1
        i += 1
    parts.append(text[start:])
    return parts


def _unescape(text: str, special: str) -> str:
    if "\\" not in text:
        return text
    out = []
    i = 0
    n = len(text)
    while i < n:
        ch = text[i]
        if ch == "\\" and i + 1 < n and text[i + 1] in special:
            out.append(text[i + 1])
            i += 2
        else:
            out.append(ch)
            i += 1
    return "".join(out)


def _field_value(raw: str, key: str) -> float:
    if not raw:
        raise LineProtocolError(f"field {key!r} has no value")
    if raw[0] == '"':
        raise LineProtocolError(f"field {key!r} is a string; only numbers and booleans are stored")
    if raw in _TRUE:
        return 1.0
    if raw in _FALSE:
        return 0.0
    try:
        if raw[-1] in "iu":
            number = int(raw[:-1])
            if raw[-1] == "u" and number < 0:
                raise ValueError
            if not -_INT64 <= number < 2 * _INT64:
                raise ValueError
            return float(number)
        # float() also accepts "nan", "inf" and "1_000"; line protocol does not.
        if not (raw[0].isdigit() or raw[0] in "+-.") or "_" in raw:
            raise ValueError
        value = float(raw)
    except ValueError:
        raise LineProtocolError(f"field {key!r} has a bad value {raw!r}") from None
    if math.isnan(value) or math.isinf(value):
        raise LineProtocolError(f"field {key!r} has a bad value {raw!r}")
    return value


def parse_line(line: str, precision: str = "ns", default_time: int | None = None) -> list[Sample]:
    """Parse one line. Returns one sample per field, or [] for blanks/comments.

    ``default_time`` (milliseconds) is used when the line has no timestamp;
    if it is ``None`` such a line is an error.
    """
    if precision not in PRECISIONS:
        raise ValueError(f"unknown precision {precision!r}")
    line = line.rstrip("\r\n")
    stripped = line.strip(" \t")
    if not stripped or stripped.startswith("#"):
        return []
    if len(line) > MAX_LINE_BYTES:
        raise LineProtocolError(f"line is {len(line)} characters, the limit is {MAX_LINE_BYTES}")
    if "\x00" in line:
        raise LineProtocolError("line contains a NUL character")
    sections = [s for s in _split(stripped, " ", quotes=True) if s]
    if len(sections) < 2:
        raise LineProtocolError("expected 'measurement[,tags] field=value[,field=value] [time]'")
    if len(sections) > 3:
        raise LineProtocolError("too many space-separated parts (escape spaces with a backslash)")

    head = _split(sections[0], ",")
    measurement = _unescape(head[0], ", \\")
    if not measurement:
        raise LineProtocolError("measurement name is empty")
    tags: list[tuple[str, str]] = []
    for item in head[1:]:
        pair = _split(item, "=")
        if len(pair) != 2 or not pair[0] or not pair[1]:
            raise LineProtocolError(f"bad tag {item!r}: expected key=value")
        key = _unescape(pair[0], ",= \\")
        if key == METRIC:
            raise LineProtocolError(f"tag key {METRIC!r} is reserved")
        tags.append((key, _unescape(pair[1], ",= \\")))

    if len(sections) == 3:
        raw_time = sections[2]
        try:
            stamp = int(raw_time)
        except ValueError:
            raise LineProtocolError(f"bad timestamp {raw_time!r}") from None
        if not -_INT64 <= stamp < _INT64:
            raise LineProtocolError(f"timestamp {raw_time} does not fit in 64 bits")
        scale = PRECISIONS[precision]
        t_ms = stamp * 1000 if scale == 0 else stamp // scale
        if not -_INT64 <= t_ms < _INT64:
            raise LineProtocolError(f"timestamp {raw_time} does not fit in 64 bits")
    elif default_time is not None:
        t_ms = default_time
    else:
        raise LineProtocolError("line has no timestamp")

    out: list[Sample] = []
    seen: set[str] = set()
    for item in _split(sections[1], ",", quotes=True):
        pair = _split(item, "=", quotes=True)
        if len(pair) != 2 or not pair[0]:
            raise LineProtocolError(f"bad field {item!r}: expected key=value")
        key = _unescape(pair[0], ",= \\")
        if key in seen:
            raise LineProtocolError(f"field {key!r} is given twice")
        seen.add(key)
        value = _field_value(pair[1], key)
        cache_key = (measurement, key, tuple(tags))
        labels = _LABELS.get(cache_key)
        if labels is None:
            name = measurement if key == "value" else f"{measurement}_{key}"
            try:
                labels = make_labels([(METRIC, name), *tags])
            except ValueError as exc:
                raise LineProtocolError(str(exc)) from None
            if len(_LABELS) >= _LABELS_LIMIT:
                _LABELS.clear()
            _LABELS[cache_key] = labels
        out.append((labels, t_ms, value))
    return out
