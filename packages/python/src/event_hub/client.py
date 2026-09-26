"""Zero-dependency client for the event-hub HTTP API.

Uses only the stdlib (``urllib.request`` + ``json``). Every method returns a
:class:`Response` (``status``, ``headers``, ``body``, ``raw``) so callers can assert on
exact status codes — the hub uses 201/202/200/404/401 meaningfully.

The critical wire details baked into this client:

* the idempotency header is **``X-Idempotency``** (English) since hub 1.1.0. The hub
  still falls back to the legacy Portuguese ``X-Idempotencia`` for old producers, but
  new code should always send the English name.
* the ingest signature header is ``X-Signature`` and is only required when the hub runs
  with ``--hmac-secret``.
"""

from __future__ import annotations

import json as _json
import urllib.error
import urllib.parse
import urllib.request
from typing import Any, Dict, List, Optional

__all__ = [
    "EventHubError",
    "HTTPError",
    "Response",
    "EventHubClient",
    "IDEMPOTENCY_HEADER",
    "LEGACY_IDEMPOTENCY_HEADER",
]

#: Inbound idempotency header the hub reads (English, since hub 1.1.0).
IDEMPOTENCY_HEADER = "X-Idempotency"

#: Legacy Portuguese alias, still accepted by the hub for old producers.
#: Do not send it from new code.
LEGACY_IDEMPOTENCY_HEADER = "X-Idempotencia"


class EventHubError(Exception):
    """Base error raised by the client (transport-level)."""


class HTTPError(EventHubError):
    """Raised by :meth:`Response.raise_for_status` on a >=400 response."""

    def __init__(self, response: "Response") -> None:
        self.response = response
        detail = response.body if response.body is not None else response.raw
        super().__init__("HTTP %s from event-hub: %r" % (response.status, detail))


class Response:
    """A parsed HTTP response from the hub."""

    __slots__ = ("status", "headers", "body", "raw")

    def __init__(self, status: int, headers: Dict[str, str], raw: bytes) -> None:
        self.status = status
        self.headers = headers
        self.raw = raw
        text = raw.decode("utf-8", errors="replace") if raw else ""
        if text:
            try:
                self.body: Any = _json.loads(text)
            except ValueError:
                self.body = text
        else:
            self.body = None

    @property
    def ok(self) -> bool:
        return 200 <= self.status < 300

    def raise_for_status(self) -> "Response":
        if not self.ok:
            raise HTTPError(self)
        return self

    def __repr__(self) -> str:
        return "<Response status=%s body=%r>" % (self.status, self.body)


class EventHubClient:
    """Client for an event-hub instance.

    :param base_url: e.g. ``http://localhost:18295``.
    :param timeout: per-request timeout in seconds.
    """

    def __init__(self, base_url: str = "http://localhost:18295", timeout: float = 10.0) -> None:
        self.base_url = base_url.rstrip("/")
        self.timeout = timeout

    # -- low level ---------------------------------------------------------
    def request(
        self,
        method: str,
        path: str,
        *,
        body: Optional[bytes] = None,
        headers: Optional[Dict[str, str]] = None,
        query: Optional[Dict[str, Any]] = None,
    ) -> Response:
        url = self.base_url + path
        if query:
            clean = {k: v for k, v in query.items() if v is not None}
            if clean:
                url += "?" + urllib.parse.urlencode(clean)
        req = urllib.request.Request(url, data=body, method=method.upper())
        for key, value in (headers or {}).items():
            req.add_header(key, value)
        try:
            with urllib.request.urlopen(req, timeout=self.timeout) as resp:
                return Response(resp.status, dict(resp.headers.items()), resp.read())
        except urllib.error.HTTPError as exc:  # 4xx/5xx still carry a useful body
            return Response(exc.code, dict(exc.headers.items()), exc.read())
        except urllib.error.URLError as exc:
            raise EventHubError("cannot reach event-hub at %s: %s" % (self.base_url, exc)) from exc

    def _json_request(
        self,
        method: str,
        path: str,
        payload: Any = None,
        *,
        headers: Optional[Dict[str, str]] = None,
        query: Optional[Dict[str, Any]] = None,
    ) -> Response:
        body = None
        hdrs = dict(headers or {})
        if payload is not None:
            body = _json.dumps(payload).encode("utf-8")
            hdrs.setdefault("Content-Type", "application/json")
        return self.request(method, path, body=body, headers=hdrs, query=query)

    # -- health / metrics --------------------------------------------------
    def health(self) -> Response:
        """``GET /health`` -> 200 ``{"ok":true,"version":...}``."""
        return self.request("GET", "/health")

    def metrics(self) -> Response:
        """``GET /metrics`` -> 200 counters."""
        return self.request("GET", "/metrics")

    # -- topics ------------------------------------------------------------
    def create_topic(self, name: str, description: Optional[str] = None) -> Response:
        """``POST /topics`` -> 201 Topic."""
        return self._json_request("POST", "/topics", {"name": name, "description": description})

    def list_topics(self) -> Response:
        """``GET /topics`` -> 200 Topic[]."""
        return self.request("GET", "/topics")

    # -- subscribers -------------------------------------------------------
    def create_subscriber(
        self,
        topic: str,
        name: str,
        *,
        url: Optional[str] = None,
        secret: Optional[str] = None,
        max_attempts: Optional[int] = None,
        backoff_ms: Optional[int] = None,
        kind: str = "webhook",
        command: Optional[str] = None,
        timeout_ms: Optional[int] = None,
    ) -> Response:
        """``POST /topics/{topic}/subscribers`` -> 201 subscriber.

        ``url`` is mandatory for ``kind="webhook"``; ``command`` for ``kind="command"``.
        """
        payload: Dict[str, Any] = {"name": name, "kind": kind}
        for key, value in (
            ("url", url),
            ("secret", secret),
            ("max_attempts", max_attempts),
            ("backoff_ms", backoff_ms),
            ("command", command),
            ("timeout_ms", timeout_ms),
        ):
            if value is not None:
                payload[key] = value
        return self._json_request(
            "POST", "/topics/%s/subscribers" % urllib.parse.quote(topic, safe=""), payload
        )

    # -- events ------------------------------------------------------------
    def publish_event(
        self,
        topic: str,
        payload: Any,
        *,
        idempotency_key: Optional[str] = None,
        signature: Optional[str] = None,
        raw: Optional[bytes] = None,
    ) -> Response:
        """``POST /events/{topic}`` -> 202 (new) or 200 with ``duplicado=true``.

        ``idempotency_key`` is sent as ``X-Idempotency`` (the header the hub reads
        since 1.1.0; it falls back to the legacy ``X-Idempotencia``). ``signature``
        (``sha256=<hex>``) is sent as ``X-Signature`` and is only enforced by hubs
        started with ``--hmac-secret``. Pass ``raw`` to send exact bytes (e.g. to match
        a pre-computed signature) instead of a JSON re-serialisation.
        """
        headers: Dict[str, str] = {}
        if idempotency_key is not None:
            headers[IDEMPOTENCY_HEADER] = idempotency_key
        if signature is not None:
            headers["X-Signature"] = signature
        if raw is not None:
            headers.setdefault("Content-Type", "application/json")
            body = raw
        else:
            body = _json.dumps(payload).encode("utf-8")
            headers.setdefault("Content-Type", "application/json")
        return self.request(
            "POST", "/events/%s" % urllib.parse.quote(topic, safe=""), body=body, headers=headers
        )

    # -- ingest ------------------------------------------------------------
    def ingest(self, raw: bytes, *, origem: Optional[str] = None) -> Response:
        """``POST /ingest?origem=`` with a raw body -> 202.

        404 ``{"error":"routing disabled..."}`` when the hub runs without ``--routes``.
        """
        body = raw.encode("utf-8") if isinstance(raw, str) else raw
        return self.request(
            "POST", "/ingest", body=body, headers={"Content-Type": "application/json"},
            query={"origem": origem},
        )

    # -- deliveries --------------------------------------------------------
    def list_deliveries(
        self,
        *,
        status: Optional[str] = None,
        topic: Optional[str] = None,
        limite: Optional[int] = None,
    ) -> Response:
        """``GET /deliveries?status=&topic=&limite=``."""
        return self.request(
            "GET", "/deliveries", query={"status": status, "topic": topic, "limite": limite}
        )

    def retry_delivery(self, delivery_id: int) -> Response:
        """``POST /deliveries/{id}/retry``."""
        return self.request("POST", "/deliveries/%s/retry" % delivery_id)

    def retry_failures(self) -> Response:
        """``POST /deliveries/retry-falhas``."""
        return self.request("POST", "/deliveries/retry-falhas")

    # -- observability -----------------------------------------------------
    def list_proxied(self, *, source: Optional[str] = None, destination: Optional[str] = None,
                     limite: Optional[int] = None) -> Response:
        """``GET /proxied``."""
        return self.request(
            "GET", "/proxied",
            query={"source": source, "destination": destination, "limite": limite},
        )

    def trace(self, **anchor: str) -> Response:
        """``GET /trace`` — exactly one anchor (tvdb/tmdb/imdb/torrent/path)."""
        return self.request("GET", "/trace", query=anchor)
