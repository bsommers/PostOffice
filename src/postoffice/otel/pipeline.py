"""Signal-agnostic OTLP export pipeline: bounded drop-oldest queue, stdlib HTTP sender, worker thread.

Routing and ack paths never touch anything here; all I/O happens on the daemon worker thread.
"""

import collections
import http.client
import json
import logging
import random
import re
import ssl
import threading
import time
import urllib.parse
from dataclasses import dataclass
from typing import Callable, Mapping, Optional, Tuple

logger = logging.getLogger(__name__)

DEFAULT_QUEUE_MAXLEN = 2048
DEFAULT_QUEUE_MAX_BYTES = 16 * 1024 * 1024
DEFAULT_BACKOFF_INITIAL = 1.0
DEFAULT_BACKOFF_MAX = 60.0
IDLE_POLL_S = 0.25

RESPONSE_READ_CAP = 64 * 1024
RETRYABLE_STATUS = frozenset({429, 502, 503, 504})


@dataclass(frozen=True)
class SendResult:
    outcome: str  # "ok" | "retry" | "drop"
    retry_after: Optional[float] = None
    detail: str = ""


class BoundedExportQueue:
    """FIFO of ``(seq, payload)`` bounded by batch count and total payload bytes.

    ``offer`` never blocks or raises and evicts the oldest entries first. The lock guards only O(1)
    deque/counter operations and is released before any ``on_drop`` callback runs.
    """

    def __init__(
        self,
        signal: str,
        maxlen: Optional[int] = None,
        max_bytes: Optional[int] = None,
        on_drop: Optional[Callable[[str, int], None]] = None,
    ) -> None:
        self.signal = signal
        self.maxlen = DEFAULT_QUEUE_MAXLEN if maxlen is None else maxlen
        self.max_bytes = DEFAULT_QUEUE_MAX_BYTES if max_bytes is None else max_bytes
        if self.maxlen <= 0:
            raise ValueError("maxlen must be > 0")
        if self.max_bytes <= 0:
            raise ValueError("max_bytes must be > 0")
        self._on_drop = on_drop
        self._dq: "collections.deque[Tuple[int, bytes]]" = collections.deque()
        self._lock = threading.Lock()
        self._next_seq = 0
        self._bytes = 0

    @property
    def total_bytes(self) -> int:
        with self._lock:
            return self._bytes

    def offer(self, payload: bytes) -> None:
        dropped = 0
        try:
            if not isinstance(payload, (bytes, bytearray)):
                dropped = 1
            else:
                size = len(payload)
                with self._lock:
                    if size > self.max_bytes:
                        dropped = 1
                    else:
                        while self._dq and (
                            len(self._dq) >= self.maxlen or self._bytes + size > self.max_bytes
                        ):
                            _, old = self._dq.popleft()
                            self._bytes -= len(old)
                            dropped += 1
                        self._dq.append((self._next_seq, bytes(payload)))
                        self._next_seq += 1
                        self._bytes += size
        except Exception:
            logger.debug("OTLP queue offer failed", exc_info=True)
            return
        if dropped:
            self.note_dropped(dropped)

    def peek(self) -> Optional[Tuple[int, bytes]]:
        with self._lock:
            return self._dq[0] if self._dq else None

    def discard(self, seq: int) -> bool:
        """Removes the head only if it is still ``seq`` (it may have been evicted while in flight)."""
        with self._lock:
            if self._dq and self._dq[0][0] == seq:
                _, old = self._dq.popleft()
                self._bytes -= len(old)
                return True
            return False

    def note_dropped(self, n: int = 1) -> None:
        if self._on_drop is None:
            return
        try:
            self._on_drop(self.signal, n)
        except Exception:
            logger.debug("OTLP on_drop callback failed", exc_info=True)

    def __len__(self) -> int:
        with self._lock:
            return len(self._dq)


class OtlpHttpSender:
    """POSTs one payload per connection using ``http.client`` (no proxies, no redirects, verified TLS)."""

    _FIXED_HEADERS = {
        "Content-Type": "application/json",
        "Connection": "close",
        "User-Agent": "postoffice-otel/1",
    }

    def __init__(self, url: str, headers: Mapping[str, str], timeout_s: float) -> None:
        self._parts = urllib.parse.urlsplit(url)
        fixed = {k.lower() for k in self._FIXED_HEADERS}
        self._headers = {k: v for k, v in dict(headers).items() if str(k).lower() not in fixed}
        self._timeout_s = timeout_s
        path = self._parts.path or "/"
        self._target = path + ("?" + self._parts.query if self._parts.query else "")
        scheme = self._parts.scheme
        host = self._parts.hostname or ""
        try:
            port = self._parts.port
        except ValueError:
            port = None
        self.label = f"{scheme}://{host}" + (f":{port}" if port else "")
        self._ssl_context = ssl.create_default_context() if scheme == "https" else None

    def post(self, payload: bytes) -> SendResult:
        conn = None
        try:
            parts = self._parts
            headers = dict(self._FIXED_HEADERS)
            headers.update(self._headers)
            if self._ssl_context is not None:
                conn = http.client.HTTPSConnection(
                    parts.hostname, parts.port, timeout=self._timeout_s, context=self._ssl_context
                )
            else:
                conn = http.client.HTTPConnection(parts.hostname, parts.port, timeout=self._timeout_s)
            conn.request("POST", self._target, body=payload, headers=headers)
            resp = conn.getresponse()
            body = resp.read(RESPONSE_READ_CAP)
            status = resp.status
            if 200 <= status < 300:
                if status == 200:
                    self._log_partial_success(body)
                return SendResult("ok")
            if status in RETRYABLE_STATUS:
                return SendResult("retry", retry_after=_parse_retry_after(resp.getheader("Retry-After")),
                                  detail=f"HTTP {status}")
            return SendResult("drop", detail=f"HTTP {status}")
        except ValueError as exc:
            return SendResult("drop", detail=type(exc).__name__)
        except (OSError, http.client.HTTPException) as exc:
            return SendResult("retry", detail=type(exc).__name__)
        except Exception as exc:  # never raise into the worker
            return SendResult("retry", detail=type(exc).__name__)
        finally:
            if conn is not None:
                try:
                    conn.close()
                except Exception:
                    pass

    def _log_partial_success(self, body: bytes) -> None:
        try:
            data = json.loads(body.decode("utf-8")) if body else None
            partial = data.get("partialSuccess") if isinstance(data, dict) else None
            if not partial or not isinstance(partial, dict):
                return
            rejected = 0
            for key in ("rejectedDataPoints", "rejectedSpans", "rejectedLogRecords"):
                try:
                    rejected += int(partial.get(key) or 0)
                except (TypeError, ValueError):
                    pass
            message = _sanitize(partial.get("errorMessage"), 200)
            logger.warning("OTLP collector %s partially rejected data: rejected=%d message=%s",
                           self.label, rejected, message)
        except Exception:
            logger.debug("OTLP partialSuccess parse failed", exc_info=True)


def _parse_retry_after(value) -> Optional[float]:
    """Retry-After as integer seconds only; HTTP-dates, negatives and junk yield ``None``."""
    if not isinstance(value, str):
        return None
    value = value.strip()
    if re.fullmatch(r"[0-9]{1,9}", value) is None:
        return None
    return float(int(value))


def _sanitize(text, limit: int) -> str:
    """Collector-controlled text: truncate and replace control characters (log injection)."""
    if not isinstance(text, str):
        return ""
    text = text[:limit]
    return "".join(" " if (ord(c) < 32 or ord(c) == 127 or 0x80 <= ord(c) < 0xA0) else c for c in text)


def compute_backoff(failures: int, initial: float, maximum: float, rng, retry_after: Optional[float] = None) -> float:
    """Delay before the next attempt: Retry-After (clamped) or capped exponential with equal jitter."""
    if retry_after is not None:
        return max(0.0, min(float(retry_after), maximum))
    base = min(maximum, initial * (2 ** min(max(failures, 1) - 1, 30)))
    return base / 2 + rng.uniform(0, base / 2)


class ExportWorker:
    """Daemon thread that periodically produces payloads and drains the queue to the sender."""

    def __init__(
        self,
        signal: str,
        queue: BoundedExportQueue,
        sender,
        *,
        produce: Optional[Callable[[], Optional[bytes]]] = None,
        interval_s: Optional[float] = None,
        backoff_initial: Optional[float] = None,
        backoff_max: Optional[float] = None,
        rng=None,
    ) -> None:
        self.signal = signal
        self._queue = queue
        self._sender = sender
        self._produce = produce
        self._interval_s = interval_s
        self._backoff_initial = DEFAULT_BACKOFF_INITIAL if backoff_initial is None else backoff_initial
        self._backoff_max = DEFAULT_BACKOFF_MAX if backoff_max is None else backoff_max
        self._rng = rng if rng is not None else random.Random()
        self._idle_poll = IDLE_POLL_S
        self._stop_event = threading.Event()
        self._thread: Optional[threading.Thread] = None
        self._lifecycle_lock = threading.Lock()
        self.consecutive_failures = 0

    @property
    def is_alive(self) -> bool:
        t = self._thread
        return t is not None and t.is_alive()

    def start(self) -> None:
        with self._lifecycle_lock:
            if self.is_alive:
                return
            self._stop_event.clear()
            self._thread = threading.Thread(
                target=self._run, name=f"postoffice-otel-{self.signal}", daemon=True
            )
            self._thread.start()

    def stop(self, join_timeout: float = 2.0) -> None:
        with self._lifecycle_lock:
            thread = self._thread
            self._stop_event.set()
            if thread is None:
                return
            if thread is not threading.current_thread():
                thread.join(timeout=join_timeout)
                if thread.is_alive():
                    logger.warning("OTLP %s export thread did not stop within %.1fs", self.signal, join_timeout)
                    return
            self._thread = None

    def _run(self) -> None:
        now = time.monotonic()
        next_tick = now
        next_send = now
        while not self._stop_event.is_set():
            try:
                now = time.monotonic()
                if self._produce is not None and self._interval_s is not None and now >= next_tick:
                    try:
                        payload = self._produce()
                        if payload is not None:
                            self._queue.offer(payload)
                    except Exception as exc:
                        logger.warning("OTLP %s snapshot failed (%s)", self.signal, type(exc).__name__)
                    next_tick = time.monotonic() + self._interval_s
                while not self._stop_event.is_set() and time.monotonic() >= next_send:
                    head = self._queue.peek()
                    if head is None:
                        break
                    seq, payload = head
                    try:
                        result = self._sender.post(payload)
                    except Exception as exc:
                        result = SendResult("retry", detail=type(exc).__name__)
                    if self._stop_event.is_set():
                        if result.outcome == "ok":
                            self._queue.discard(seq)
                        return
                    if result.outcome == "retry":
                        self.consecutive_failures += 1
                        delay = compute_backoff(
                            self.consecutive_failures, self._backoff_initial, self._backoff_max,
                            self._rng, result.retry_after,
                        )
                        next_send = time.monotonic() + delay
                        level = logging.WARNING if self.consecutive_failures == 1 else logging.DEBUG
                        logger.log(level, "OTLP %s send failed (%s), retry in %.1fs", self.signal,
                                   _sanitize(result.detail, 80), delay)
                        break
                    if self.consecutive_failures:
                        logger.info("OTLP %s export recovered after %d failed attempt(s)",
                                    self.signal, self.consecutive_failures)
                    self.consecutive_failures = 0
                    self._queue.discard(seq)
                    if result.outcome == "drop":
                        self._queue.note_dropped()
                        logger.warning("OTLP %s batch dropped (%s)", self.signal, _sanitize(result.detail, 80))
                now = time.monotonic()
                deadlines = [self._idle_poll]
                if self._produce is not None and self._interval_s is not None:
                    deadlines.append(next_tick - now)
                if len(self._queue):
                    deadlines.append(next_send - now)
                self._stop_event.wait(max(0.0, min(deadlines)))
            except Exception:
                logger.exception("OTLP %s export loop error", self.signal)
                self._stop_event.wait(self._idle_poll)
