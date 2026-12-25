"""The query language: a small subset of PromQL.

    cpu_usage{host="a", dc=~"eu-.*"}            latest value of matching series
    rate(requests_total[5m])                    per-second increase over a window
    avg_over_time(temperature{site="x"}[1h])    also sum_, min_, max_, count_, last_
    quantile_over_time(0.95, latency[10m])      95th percentile over a window
    increase(requests_total[1h])                total increase over a window
    sum by (dc) (rate(requests_total[5m]))      also avg, min, max, count

Grammar:

    expr      = aggregate | call | selector
    aggregate = AGG [ "by" "(" names ")" ] "(" expr ")"
              | AGG "(" expr ")" [ "by" "(" names ")" ]
    call      = FUNC "(" [ number "," ] selector "[" duration "]" ")"
    selector  = name [ "{" matchers "}" ] | "{" matchers "}"
    matcher   = label ( "=" | "!=" | "=~" | "!~" ) string
    label     = name | string        (quotes allow any characters: {"my tag"="x"})

Parsing produces a small tree of ``Selector``, ``Call`` and ``Aggregate``
nodes. ``str(node)`` gives back query text that parses to the same tree.
"""

from __future__ import annotations

import re
from dataclasses import dataclass

from chronodb.errors import QueryError
from chronodb.labels import METRIC, Matcher, quote_name
from chronodb.timeutil import format_duration, parse_duration

RANGE_FUNCS = (
    "rate",
    "increase",
    "sum_over_time",
    "avg_over_time",
    "min_over_time",
    "max_over_time",
    "count_over_time",
    "last_over_time",
    "quantile_over_time",
)
AGGREGATES = ("sum", "avg", "min", "max", "count")
MAX_QUERY_CHARS = 4096
MAX_DEPTH = 16


@dataclass(frozen=True)
class Selector:
    matchers: tuple[Matcher, ...]

    def __str__(self) -> str:
        name = ""
        rest = []
        for m in self.matchers:
            if m.name == METRIC and m.op == "=" and not name and _NAME.fullmatch(m.value):
                name = m.value
            else:
                rest.append(str(m))
        if rest or not name:
            return f"{name}{{{','.join(rest)}}}"
        return name


@dataclass(frozen=True)
class Call:
    func: str
    selector: Selector
    window: int  # milliseconds
    param: float | None = None  # the quantile, for quantile_over_time

    def __str__(self) -> str:
        inner = f"{self.selector}[{format_duration(self.window)}]"
        if self.param is not None:
            return f"{self.func}({self.param!r}, {inner})"
        return f"{self.func}({inner})"


@dataclass(frozen=True)
class Aggregate:
    op: str
    by: tuple[str, ...]
    expr: Selector | Call | Aggregate

    def __str__(self) -> str:
        by = f" by ({', '.join(quote_name(b) for b in self.by)})" if self.by else ""
        return f"{self.op}{by} ({self.expr})"


Expr = Selector | Call | Aggregate

_NAME = re.compile(r"[A-Za-z_:][A-Za-z0-9_:]*")
_TOKEN = re.compile(
    r"""
    (?P<space>\s+)
  | (?P<duration>\d+(?:ms|[smhdwy])(?:\d+(?:ms|[smhdwy]))*)
  | (?P<number>[+-]?(?:\d+\.?\d*(?:[eE][+-]?\d+)?|\.\d+(?:[eE][+-]?\d+)?))
  | (?P<name>[A-Za-z_:][A-Za-z0-9_:]*)
  | (?P<string>"(?:[^"\\\n]|\\.)*"|'(?:[^'\\\n]|\\.)*')
  | (?P<op>=~|!~|!=|=|[{}()\[\],])
    """,
    re.VERBOSE,
)
_ESCAPES = {"n": "\n", "t": "\t", "\\": "\\", '"': '"', "'": "'"}


def _unquote(token: str) -> str:
    body = token[1:-1]
    if "\\" not in body:
        return body
    out = []
    i = 0
    while i < len(body):
        ch = body[i]
        if ch == "\\":
            nxt = body[i + 1]
            if nxt not in _ESCAPES:
                raise QueryError(f"unknown escape \\{nxt} in string {token}")
            out.append(_ESCAPES[nxt])
            i += 2
        else:
            out.append(ch)
            i += 1
    return "".join(out)


class _Parser:
    def __init__(self, text: str) -> None:
        self.text = text
        self.tokens: list[tuple[str, str, int]] = []
        pos = 0
        while pos < len(text):
            m = _TOKEN.match(text, pos)
            if m is None:
                raise QueryError(f"unexpected character {text[pos]!r} at position {pos + 1}")
            kind = m.lastgroup or ""
            if kind != "space":
                self.tokens.append((kind, m.group(), pos))
            pos = m.end()
        self.i = 0

    def peek(self) -> tuple[str, str]:
        if self.i < len(self.tokens):
            kind, text, _ = self.tokens[self.i]
            return kind, text
        return "end", ""

    def fail(self, wanted: str) -> QueryError:
        if self.i < len(self.tokens):
            _, text, pos = self.tokens[self.i]
            return QueryError(f"expected {wanted} but found {text!r} at position {pos + 1}")
        return QueryError(f"expected {wanted} but the query ended")

    def take(self, text: str) -> None:
        if self.peek() != ("op", text):
            raise self.fail(repr(text))
        self.i += 1

    def name(self, wanted: str) -> str:
        kind, text = self.peek()
        if kind != "name":
            raise self.fail(wanted)
        self.i += 1
        return text

    def label(self) -> str:
        """A label name: an identifier, or any text in quotes."""
        kind, text = self.peek()
        if kind == "string":
            self.i += 1
            name = _unquote(text)
            if not name:
                raise QueryError("a label name is empty")
            return name
        if kind == "name" and ":" not in text:
            self.i += 1
            return text
        raise self.fail("a label name")

    def expr(self, depth: int = 0) -> Expr:
        if depth > MAX_DEPTH:
            raise QueryError(f"query is nested more than {MAX_DEPTH} levels deep")
        kind, text = self.peek()
        if kind == "name":
            after = self.tokens[self.i + 1][1] if self.i + 1 < len(self.tokens) else ""
            if text in AGGREGATES and after in ("(", "by"):
                return self.aggregate(depth)
            if text in RANGE_FUNCS and after == "(":
                return self.call()
            if after == "(":
                known = ", ".join((*RANGE_FUNCS, *AGGREGATES))
                raise QueryError(f"unknown function {text!r}; known functions: {known}")
        return self.selector()

    def names(self) -> tuple[str, ...]:
        self.take("(")
        out = []
        while self.peek() != ("op", ")"):
            out.append(self.label())
            if self.peek() == ("op", ","):
                self.i += 1
            elif self.peek() != ("op", ")"):
                raise self.fail("',' or ')'")
        self.take(")")
        if len(set(out)) != len(out):
            raise QueryError("a label is listed twice after 'by'")
        return tuple(sorted(out))

    def aggregate(self, depth: int) -> Aggregate:
        op = self.name("an aggregation")
        by: tuple[str, ...] | None = None
        if self.peek() == ("name", "by"):
            self.i += 1
            by = self.names()
        self.take("(")
        inner = self.expr(depth + 1)
        self.take(")")
        if self.peek() == ("name", "by"):
            if by is not None:
                raise QueryError("'by' is given twice")
            self.i += 1
            by = self.names()
        return Aggregate(op, by or (), inner)

    def call(self) -> Call:
        func = self.name("a function")
        self.take("(")
        param = None
        if func == "quantile_over_time":
            kind, text = self.peek()
            if kind != "number":
                raise self.fail("a quantile between 0 and 1")
            self.i += 1
            param = float(text)
            if not 0.0 <= param <= 1.0:
                raise QueryError(f"quantile must be between 0 and 1, got {text}")
            self.take(",")
        selector = self.selector()
        if self.peek() != ("op", "["):
            raise QueryError(f"{func}() needs a time window, for example {func}({selector}[5m])")
        self.i += 1
        kind, text = self.peek()
        if kind != "duration":
            raise self.fail("a duration such as 5m")
        self.i += 1
        try:
            window = parse_duration(text)
        except ValueError as exc:
            raise QueryError(str(exc)) from None
        self.take("]")
        self.take(")")
        return Call(func, selector, window, param)

    def selector(self) -> Selector:
        matchers: list[Matcher] = []
        kind, text = self.peek()
        if kind == "name":
            self.i += 1
            matchers.append(Matcher(METRIC, "=", text))
        elif (kind, text) != ("op", "{"):
            raise self.fail("a metric name or '{'")
        if self.peek() == ("op", "{"):
            self.i += 1
            while self.peek() != ("op", "}"):
                label = self.label()
                kind, op = self.peek()
                if kind != "op" or op not in ("=", "!=", "=~", "!~"):
                    raise self.fail("one of = != =~ !~")
                self.i += 1
                kind, value = self.peek()
                if kind != "string":
                    raise self.fail("a quoted string")
                self.i += 1
                matchers.append(Matcher(label, op, _unquote(value)))
                if self.peek() == ("op", ","):
                    self.i += 1
                elif self.peek() != ("op", "}"):
                    raise self.fail("',' or '}'")
            self.take("}")
        if not any(not m.matches("") for m in matchers):
            # The same rule as Prometheus: a selector that could match every
            # series in the database is almost always a mistake.
            raise QueryError(
                "a selector needs a metric name or at least one matcher that "
                "does not match the empty string"
            )
        return Selector(tuple(matchers))


def parse(text: str) -> Expr:
    """Parse query text. Raises ``QueryError`` with a position on bad input."""
    if len(text) > MAX_QUERY_CHARS:
        raise QueryError(f"query is {len(text)} characters, the limit is {MAX_QUERY_CHARS}")
    if not text.strip():
        raise QueryError("the query is empty")
    parser = _Parser(text)
    tree = parser.expr()
    if parser.i != len(parser.tokens):
        raise parser.fail("the end of the query")
    return tree
