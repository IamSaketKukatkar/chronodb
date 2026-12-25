from __future__ import annotations

import http.client
import json
import threading
import urllib.error
import urllib.parse
import urllib.request

import pytest

from chronodb.cli import main
from chronodb.db import DB, Options
from chronodb.errors import UsageError
from chronodb.fs import MemFileSystem
from chronodb.server import MAX_BODY_BYTES, check_loopback, make_server


@pytest.fixture
def served():
    db = DB.open(fs=MemFileSystem(), options=Options(block_range=60_000))
    server = make_server(db, "127.0.0.1", 0)
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    yield f"http://127.0.0.1:{server.server_address[1]}", db
    server.shutdown()
    server.server_close()
    thread.join(timeout=5)
    db.close()


def call(url, body=None, headers=None):
    request = urllib.request.Request(url, data=body, headers=headers or {})
    try:
        with urllib.request.urlopen(request, timeout=10) as response:
            return response.status, json.loads(response.read()), response.headers
    except urllib.error.HTTPError as exc:
        return exc.code, json.loads(exc.read()), exc.headers


LINES = (
    "cpu,host=a usage=10 1000\n"
    "cpu,host=a usage=20 2000\r\n"
    "# a comment\n"
    "\n"
    "cpu,host=b,ville=Zürich usage=5 2000\n"
).encode()


def test_write_then_query(served):
    base, db = served
    status, doc, headers = call(f"{base}/write?precision=ms", LINES)
    assert (status, doc) == (200, {"accepted": 3, "duplicate": 0, "out_of_order": 0, "too_old": 0})
    assert headers["Content-Type"] == "application/json; charset=utf-8"
    assert headers["X-Content-Type-Options"] == "nosniff"
    assert "Access-Control-Allow-Origin" not in headers

    status, doc, _ = call(f"{base}/query?q=cpu_usage&start=0&end=5000")
    assert status == 200
    assert doc["result"][0] == {
        "labels": {"__name__": "cpu_usage", "host": "a"},
        "points": [[1000, 10.0], [2000, 20.0]],
    }
    q = urllib.parse.quote('sum(max_over_time(cpu_usage{ville!="x"}[5s]))')
    status, doc, _ = call(f"{base}/query?q={q}&start=2000&end=2000&step=1s")
    assert doc == {"result": [{"labels": {}, "points": [[2000, 25.0]]}]}
    status, doc, _ = call(
        f"{base}/query?q=cpu_usage&start=1970-01-01T00:00:02Z&end=3000&step=1s&lookback=1s"
    )
    assert [p[0] for p in doc["result"][0]["points"]] == [2000]
    # Sending the same lines again changes nothing.
    assert call(f"{base}/write?precision=ms", LINES)[1]["accepted"] == 0
    assert len(db.select([])) == 2


def test_series_stats_health(served):
    base, _ = served
    call(f"{base}/write?precision=ms", LINES)
    assert call(f"{base}/healthz")[1]["status"] == "ok"
    status, doc, _ = call(f"{base}/series")
    assert len(doc["series"]) == 2
    match = urllib.parse.quote('{ville="Zürich"}')
    status, doc, _ = call(f"{base}/series?match={match}")
    assert doc["series"] == [{"__name__": "cpu_usage", "host": "b", "ville": "Zürich"}]
    status, doc, _ = call(f"{base}/stats")
    assert status == 200 and doc["samples"] == 3


def test_bad_requests(served):
    base, db = served
    status, doc, _ = call(f"{base}/write?precision=ms", b"cpu usage=1 1000\nnot a line\n")
    assert status == 400 and "line 2" in doc["error"] and "nothing was written" in doc["error"]
    assert db.select([]) == []  # all or nothing
    assert call(f"{base}/write?precision=hours", b"x")[0] == 400
    assert call(f"{base}/write", b"\xff\xfe")[0] == 400
    assert call(f"{base}/nope", b"x")[0] == 404
    assert call(f"{base}/nope")[0] == 404
    assert call(f"{base}/query")[0] == 400
    for query in ["q=cpu%7B", "q=rate(cpu)", "q=cpu&step=0s", "q=cpu&start=soon",
                  "q=cpu&start=5&end=1", "q=rate(cpu[5m])", "q=cpu&step=1ms&start=0&end=99999999"]:  # fmt: skip
        status, doc, _ = call(f"{base}/query?{query}")
        assert status == 400 and doc["error"], query
    assert call(f"{base}/series?match=rate(cpu[5m])")[0] == 400


def test_body_size_limit_and_missing_length(served):
    base, _ = served
    host, port = base[7:].split(":")
    conn = http.client.HTTPConnection(host, int(port), timeout=10)
    conn.putrequest("POST", "/write")
    conn.putheader("Content-Length", str(MAX_BODY_BYTES + 1))
    conn.endheaders()
    response = conn.getresponse()
    assert response.status == 413
    conn.close()
    conn = http.client.HTTPConnection(host, int(port), timeout=10)
    conn.putrequest("POST", "/write")
    conn.endheaders()
    assert conn.getresponse().status == 411
    conn.close()


@pytest.mark.parametrize("host", ["evil.example", "evil.example:80", "192.168.1.5:8428", ""])
def test_requests_for_another_host_name_are_refused(served, host):
    """Stops a web page elsewhere from reaching the server through DNS rebinding."""
    base, _ = served
    status, doc, _ = call(f"{base}/stats", headers={"Host": host})
    assert status == 403 and "localhost" in doc["error"]
    assert call(f"{base}/write", b"cpu usage=1 1", headers={"Host": host})[0] == 403


@pytest.mark.parametrize(
    "host", ["localhost", "localhost:1234", "127.0.0.1", "[::1]:8428", "LOCALHOST"]
)
def test_loopback_host_names_are_accepted(served, host):
    base, _ = served
    assert call(f"{base}/healthz", headers={"Host": host})[0] == 200


@pytest.mark.parametrize("host", ["0.0.0.0", "192.168.1.5", "example.com", "::", ""])  # noqa: S104
def test_refuses_to_listen_beyond_loopback(host, tmp_path, capsys):
    with pytest.raises(UsageError, match="only binds to loopback"):
        check_loopback(host)
    assert main(["serve", str(tmp_path / "db"), "--host", host, "--port", "0"]) == 2
    assert "refusing to listen" in capsys.readouterr().err
    assert not (tmp_path / "db").exists()


def test_loopback_addresses_pass():
    for host in ["127.0.0.1", "127.8.8.8", "::1", "localhost"]:
        check_loopback(host)
