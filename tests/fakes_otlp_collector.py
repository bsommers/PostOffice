"""Loopback fake OTLP/HTTP collector for hermetic exporter tests (Phase 10).

Modes: "ok" (serve the configured response), "down" (connections refused),
"slow" (sleep ``set_delay`` seconds before answering). ``set_response`` covers
400/429/500/503/redirect/partial-success bodies.
"""

import json
import threading
import time
from dataclasses import dataclass
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from typing import Any, Callable, Dict, List, Optional


def wait_until(predicate: Callable[[], bool], timeout: float = 5.0, interval: float = 0.01) -> bool:
    """Polls ``predicate`` until truthy or ``timeout`` elapses."""
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if predicate():
            return True
        time.sleep(interval)
    return bool(predicate())


@dataclass
class RecordedRequest:
    path: str
    method: str
    headers: Dict[str, str]
    body: bytes
    json: Optional[Any]


class _Server(ThreadingHTTPServer):
    daemon_threads = True
    allow_reuse_address = True


class FakeOtlpCollector:
    def __init__(self) -> None:
        self.port = 0
        self.requests: List[RecordedRequest] = []
        self._lock = threading.Lock()
        self._mode = "ok"
        self._status = 200
        self._resp_headers: Dict[str, str] = {}
        self._resp_body = b"{}"
        self._delay = 0.0
        self._release = threading.Event()
        self._server: Optional[_Server] = None
        self._thread: Optional[threading.Thread] = None

    @property
    def url(self) -> str:
        return f"http://127.0.0.1:{self.port}"

    # -- lifecycle ---------------------------------------------------------
    def _make_handler(self):
        outer = self

        class Handler(BaseHTTPRequestHandler):
            protocol_version = "HTTP/1.1"

            def log_message(self, fmt, *args):  # silence request logging
                pass

            def _handle(self):
                length = int(self.headers.get("Content-Length") or 0)
                body = self.rfile.read(length) if length else b""
                try:
                    parsed = json.loads(body.decode("utf-8")) if body else None
                except Exception:
                    parsed = None
                rec = RecordedRequest(
                    path=self.path,
                    method=self.command,
                    headers={k.lower(): v for k, v in self.headers.items()},
                    body=body,
                    json=parsed,
                )
                with outer._lock:
                    outer.requests.append(rec)
                    mode, status = outer._mode, outer._status
                    headers = dict(outer._resp_headers)
                    resp_body = outer._resp_body
                    delay = outer._delay
                if mode == "slow":
                    outer._release.wait(delay)
                self.send_response(status)
                for k, v in headers.items():
                    self.send_header(k, v)
                self.send_header("Content-Length", str(len(resp_body)))
                self.send_header("Connection", "close")
                self.end_headers()
                try:
                    self.wfile.write(resp_body)
                except Exception:
                    pass
                self.close_connection = True

            do_POST = _handle
            do_PUT = _handle
            do_GET = _handle

        return Handler

    def _bind(self, port: int) -> None:
        deadline = time.monotonic() + 2.0
        while True:
            try:
                self._server = _Server(("127.0.0.1", port), self._make_handler())
                break
            except OSError:
                if time.monotonic() > deadline:
                    raise
                time.sleep(0.02)
        self.port = self._server.server_address[1]
        self._thread = threading.Thread(
            target=self._server.serve_forever, kwargs={"poll_interval": 0.02}, daemon=True
        )
        self._thread.start()

    def _close_server(self) -> None:
        server, thread = self._server, self._thread
        self._server = self._thread = None
        if server is not None:
            server.shutdown()
            server.server_close()
        if thread is not None:
            thread.join(timeout=2.0)

    def start(self) -> "FakeOtlpCollector":
        self._release.clear()
        self._bind(0)
        return self

    def stop(self) -> None:
        self._release.set()
        self._close_server()

    def __enter__(self) -> "FakeOtlpCollector":
        return self.start()

    def __exit__(self, *exc) -> None:
        self.stop()

    # -- behaviour hooks ---------------------------------------------------
    def set_mode(self, mode: str) -> None:
        if mode not in ("ok", "down", "slow"):
            raise ValueError(mode)
        prev = self._mode
        self._mode = mode
        if mode == "down" and self._server is not None:
            self._release.set()
            self._close_server()
        elif prev == "down" and mode != "down" and self._server is None:
            self._release.clear()
            self._bind(self.port)

    def set_response(self, status: int = 200, headers: Optional[Dict[str, str]] = None, body: bytes = b"{}") -> None:
        with self._lock:
            self._status = status
            self._resp_headers = dict(headers or {})
            self._resp_body = body

    def set_delay(self, seconds: float) -> None:
        self._delay = seconds

    def clear(self) -> None:
        with self._lock:
            self.requests.clear()

    def wait_for_requests(self, count: int, timeout: float = 5.0) -> bool:
        return wait_until(lambda: len(self.requests) >= count, timeout)


# -- OTLP trace helpers (Phase 12): import these instead of re-parsing OTLP JSON in each test -----
def flatten_spans(requests) -> List[Dict[str, Any]]:
    """Every span of every ``/v1/traces`` request, in arrival order."""
    spans: List[Dict[str, Any]] = []
    for req in requests:
        if req.path != "/v1/traces" or not isinstance(req.json, dict):
            continue
        for rs in req.json.get("resourceSpans", []):
            for ss in rs.get("scopeSpans", []):
                spans.extend(ss.get("spans", []))
    return spans


def find_span(spans, name: str) -> Optional[Dict[str, Any]]:
    """First span called ``name`` or ``None``."""
    for span in spans:
        if span.get("name") == name:
            return span
    return None


def span_attr_map(span: Dict[str, Any]) -> Dict[str, Any]:
    """``{key: stringValue | intValue}`` for a span's attributes (intValue stays the decimal string)."""
    out: Dict[str, Any] = {}
    for kv in span.get("attributes", []):
        value = kv["value"]
        out[kv["key"]] = value.get("stringValue", value.get("intValue"))
    return out
