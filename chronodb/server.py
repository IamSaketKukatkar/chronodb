"""An optional HTTP endpoint, for this machine only.

    POST /write?precision=ms     body: line protocol
    GET  /query?q=...&start=...&end=...&step=...&lookback=...
    GET  /series?match=...
    GET  /stats
    GET  /healthz

There is no authentication, so the server refuses to listen on anything but
the loopback interface, and refuses requests whose Host header is not a
loopback name (a web page on another site cannot reach it through DNS
tricks). It is a convenience for local tools, not a network service.
"""

from __future__ import annotations

import ipaddress
import json
import math
import socket
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import parse_qs, urlsplit

from chronodb import __version__
from chronodb.db import DB
from chronodb.engine import DEFAULT_LOOKBACK, Series, query_range, query_raw
from chronodb.errors import ChronoError, LineProtocolError, QueryError, UsageError
from chronodb.lineproto import PRECISIONS, parse_line
from chronodb.ql import Selector, parse
from chronodb.timeutil import parse_duration, parse_time

MAX_BODY_BYTES = 16 * 1024 * 1024
SOCKET_TIMEOUT = 30
LOOPBACK_NAMES = {"localhost", "127.0.0.1", "[::1]", "::1"}


def check_loopback(host: str) -> None:
    """Raise ``UsageError`` unless ``host`` is a loopback address."""
    if host == "localhost":
        return
    try:
        if ipaddress.ip_address(host).is_loopback:
            return
    except ValueError:
        pass
    raise UsageError(
        f"refusing to listen on {host!r}: the HTTP endpoint has no authentication "
        "and only binds to loopback (127.0.0.1, ::1 or localhost)"
    )


def json_value(v: float) -> float | str:
    """JSON has no NaN or Infinity; send those as strings."""
    if math.isnan(v):
        return "NaN"
    if math.isinf(v):
        return "+Inf" if v > 0 else "-Inf"
    return v


def series_to_json(result: list[Series]) -> list[dict]:
    return [
        {"labels": s.labels, "points": [[t, json_value(v)] for t, v in s.points]} for s in result
    ]


def run_query(db: DB, params: dict[str, str]) -> list[Series]:
    """Shared by the HTTP endpoint and tests: evaluate from string parameters."""
    text = params.get("q", "")
    span = db.time_range()
    try:
        start = parse_time(params["start"]) if "start" in params else (span[0] if span else 0)
        end = parse_time(params["end"]) if "end" in params else (span[1] if span else 0)
        lookback = parse_duration(params["lookback"]) if "lookback" in params else DEFAULT_LOOKBACK
        step = parse_duration(params["step"]) if "step" in params else None
    except ValueError as exc:
        raise QueryError(str(exc)) from None
    if step is None:
        return query_raw(db, text, start, end)
    return query_range(db, text, start, end, step, lookback)


class _Handler(BaseHTTPRequestHandler):
    server_version = f"chronodb/{__version__}"
    protocol_version = "HTTP/1.1"
    timeout = SOCKET_TIMEOUT
    db: DB  # set on the subclass made by make_server

    def log_message(self, format: str, *args: object) -> None:  # noqa: A002
        if getattr(self.server, "quiet", True):
            return
        super().log_message(format, *args)

    def _send(self, status: int, doc: dict | list) -> None:
        body = json.dumps(doc, ensure_ascii=False, allow_nan=False).encode("utf-8")
        self.send_response(status)
        self.send_header("Content-Type", "application/json; charset=utf-8")
        self.send_header("Content-Length", str(len(body)))
        self.send_header("X-Content-Type-Options", "nosniff")
        self.send_header("Cache-Control", "no-store")
        self.end_headers()
        self.wfile.write(body)

    def _fail(self, status: int, message: str) -> None:
        self.close_connection = True
        self._send(status, {"error": message})

    def _host_ok(self) -> bool:
        host = self.headers.get("Host", "")
        name = host.rsplit(":", 1)[0] if host.count(":") == 1 or host.startswith("[") else host
        if name.startswith("[") and "]" in name:
            name = name[: name.index("]") + 1]
        if name.lower() in LOOPBACK_NAMES:
            return True
        self._fail(403, "this endpoint only answers requests addressed to localhost")
        return False

    def _params(self) -> tuple[str, dict[str, str]]:
        url = urlsplit(self.path)
        return url.path, {k: v[-1] for k, v in parse_qs(url.query, keep_blank_values=True).items()}

    def do_GET(self) -> None:  # noqa: N802
        if not self._host_ok():
            return
        path, params = self._params()
        try:
            if path == "/healthz":
                self._send(200, {"status": "ok", "version": __version__})
            elif path == "/query":
                if "q" not in params:
                    raise QueryError("the q parameter (the query) is missing")
                self._send(200, {"result": series_to_json(run_query(self.db, params))})
            elif path == "/series":
                matchers = []
                if params.get("match"):
                    tree = parse(params["match"])
                    if not isinstance(tree, Selector):
                        raise QueryError("match must be a plain selector")
                    matchers = list(tree.matchers)
                self._send(200, {"series": [dict(lb) for lb in self.db.series(matchers)]})
            elif path == "/stats":
                self._send(200, self.db.stats())
            else:
                self._fail(404, f"no such endpoint: {path}")
        except QueryError as exc:
            self._fail(400, str(exc))
        except ChronoError as exc:
            self._fail(500, str(exc))

    def do_POST(self) -> None:  # noqa: N802
        if not self._host_ok():
            return
        path, params = self._params()
        if path != "/write":
            self._fail(404, f"no such endpoint: {path}")
            return
        precision = params.get("precision", "ns")
        if precision not in PRECISIONS:
            self._fail(400, f"precision must be one of {', '.join(PRECISIONS)}")
            return
        raw_length = self.headers.get("Content-Length", "")
        if not raw_length.isdigit():
            self._fail(411, "a Content-Length header is required")
            return
        length = int(raw_length)
        if length > MAX_BODY_BYTES:
            self._fail(413, f"body is {length} bytes, the limit is {MAX_BODY_BYTES}")
            return
        body = self.rfile.read(length)
        if len(body) != length:
            self._fail(400, "the body ended before Content-Length bytes arrived")
            return
        try:
            text = body.decode("utf-8")
        except UnicodeDecodeError:
            self._fail(400, "the body is not valid UTF-8")
            return
        now = time.time_ns() // 1_000_000
        samples = []
        for number, line in enumerate(text.split("\n"), 1):
            try:
                samples.extend(parse_line(line, precision, now))
            except LineProtocolError as exc:
                # All or nothing: one bad line and none of the body is written.
                self._fail(400, f"line {number}: {exc}; nothing was written")
                return
        try:
            outcome = self.db.append(samples)
        except ChronoError as exc:
            self._fail(500, str(exc))
            return
        self._send(
            200,
            {
                "accepted": outcome.accepted,
                "duplicate": outcome.duplicate,
                "out_of_order": outcome.out_of_order,
                "too_old": outcome.too_old,
            },
        )


def make_server(db: DB, host: str, port: int, quiet: bool = True) -> ThreadingHTTPServer:
    """Build (but do not start) the server. ``port`` 0 picks a free port."""
    check_loopback(host)
    handler = type("Handler", (_Handler,), {"db": db})

    class Server(ThreadingHTTPServer):
        daemon_threads = True
        address_family = socket.AF_INET6 if ":" in host else socket.AF_INET

    try:
        server = Server((host, port), handler)
    except OSError as exc:
        raise ChronoError(f"cannot listen on {host}:{port}: {exc.strerror or exc}") from None
    server.quiet = quiet  # type: ignore[attr-defined]
    return server
