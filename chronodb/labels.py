"""Series identity and label matchers.

A series is identified by its labels: a set of name=value pairs. The metric
name is just the label ``__name__``. Inside the engine a label set is a tuple
of (name, value) pairs sorted by name, so it can be a dict key and two equal
sets always compare equal.
"""

from __future__ import annotations

import re
from collections.abc import Iterable, Mapping
from dataclasses import dataclass, field

from chronodb.errors import QueryError

Labels = tuple[tuple[str, str], ...]

METRIC = "__name__"
MAX_LABELS = 64
MAX_NAME_BYTES = 256
MAX_VALUE_BYTES = 4096
MAX_REGEX_CHARS = 256


def make_labels(pairs: Mapping[str, str] | Iterable[tuple[str, str]]) -> Labels:
    """Validate and normalise a label set.

    Raises ``ValueError`` with a plain-English reason. A label with an empty
    value is the same as no label (as in Prometheus), so it is dropped.
    """
    items = pairs.items() if isinstance(pairs, Mapping) else pairs
    seen: dict[str, str] = {}
    for name, value in items:
        if not isinstance(name, str) or not isinstance(value, str):
            raise ValueError("label names and values must be text")
        if not name:
            raise ValueError("a label name is empty")
        if name in seen:
            raise ValueError(f"label {name!r} is given twice")
        for what, text, limit in (
            ("name", name, MAX_NAME_BYTES),
            ("value", value, MAX_VALUE_BYTES),
        ):
            if "\x00" in text:
                raise ValueError(f"label {what} {text!r} contains a NUL character")
            try:
                size = len(text.encode("utf-8"))
            except UnicodeEncodeError:
                raise ValueError(f"label {what} {text!r} is not valid Unicode") from None
            if size > limit:
                raise ValueError(f"label {what} is {size} bytes, the limit is {limit}")
        if value:
            seen[name] = value
    if not seen:
        raise ValueError("a series needs at least one label")
    if len(seen) > MAX_LABELS:
        raise ValueError(f"{len(seen)} labels on one series, the limit is {MAX_LABELS}")
    return tuple(sorted(seen.items()))


_IDENTIFIER = re.compile(r"[A-Za-z_][A-Za-z0-9_]*")


def quote(text: str) -> str:
    """A double-quoted string the query parser reads back as ``text``."""
    escaped = text.replace("\\", "\\\\").replace('"', '\\"').replace("\n", "\\n")
    return f'"{escaped}"'


def quote_name(name: str) -> str:
    """A label name as query text: bare if it is an identifier, else quoted."""
    return name if _IDENTIFIER.fullmatch(name) else quote(name)


def format_labels(labels: Labels) -> str:
    """Render as ``name{a="1",b="2"}`` for people."""
    name = ""
    parts = []
    for key, value in labels:
        if key == METRIC:
            name = value
        else:
            parts.append(f"{quote_name(key)}={quote(value)}")
    if parts:
        return f"{name}{{{','.join(parts)}}}"
    return name or "{}"


@dataclass(frozen=True)
class Matcher:
    """One condition on one label: ``=``, ``!=``, ``=~`` or ``!~``.

    A missing label counts as the empty string. Regular expressions must match
    the whole value.
    """

    name: str
    op: str
    value: str
    _regex: re.Pattern[str] | None = field(default=None, compare=False, repr=False)

    def __post_init__(self) -> None:
        if self.op not in ("=", "!=", "=~", "!~"):
            raise QueryError(f"unknown matcher operator {self.op!r}")
        if self.op in ("=~", "!~"):
            if len(self.value) > MAX_REGEX_CHARS:
                raise QueryError(
                    f"regular expression is {len(self.value)} characters, "
                    f"the limit is {MAX_REGEX_CHARS}"
                )
            try:
                compiled = re.compile(self.value)
            except re.error as exc:
                raise QueryError(f"bad regular expression {self.value!r}: {exc}") from None
            object.__setattr__(self, "_regex", compiled)

    def matches(self, value: str) -> bool:
        if self.op == "=":
            return value == self.value
        if self.op == "!=":
            return value != self.value
        hit = self._regex.fullmatch(value) is not None  # type: ignore[union-attr]
        return hit if self.op == "=~" else not hit

    def __str__(self) -> str:
        return f"{quote_name(self.name)}{self.op}{quote(self.value)}"


def labels_match(labels: Labels, matchers: Iterable[Matcher]) -> bool:
    lookup = dict(labels)
    return all(m.matches(lookup.get(m.name, "")) for m in matchers)
