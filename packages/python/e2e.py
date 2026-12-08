#!/usr/bin/env python3
"""Real end-to-end test of the event-hub Python client against a live hub.

Proves, with real HTTP and no mocks:
  1. create_topic / list_topics
  2. create_subscriber (webhook) pointing at a receiver
  3. publish_event -> the hub actually delivers to the receiver
  4. the delivery signature validates via verify_delivery_signature
  5. idempotency: `X-Idempotency` (client) dedupes (2nd POST -> duplicado=true, same id)
  6. the legacy `X-Idempotencia` alias still dedupes raw requests (back-compat)
  7. two different keys stay distinct events
  8. health / metrics / list_deliveries / 404 on unknown topic

Receiver placement
------------------
The receiver always runs on the host. It binds port 0 (the OS assigns a free
port, read back from the socket) and the hub delivers to
``http://${RECEIVER_HOST:-127.0.0.1}:<port>/hook``. The containerized hub is
started with ``--network host`` so it reaches the host loopback directly.

    HUB=http://127.0.0.1:18295 python packages/python/e2e.py
"""

from __future__ import annotations

import json
import os
import sys
import threading
import time
import urllib.error
import urllib.request
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from typing import Any, Dict, List, Optional

try:
    from nervature import (
        LEGACY_IDEMPOTENCY_HEADER,
        EventHubClient,
        verify_delivery_signature,
    )
except ModuleNotFoundError:  # runnable straight from a checkout: python packages/python/e2e.py
    sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), "src"))
    from nervature import (
        LEGACY_IDEMPOTENCY_HEADER,
        EventHubClient,
        verify_delivery_signature,
    )

HUB = os.environ.get("HUB", "http://127.0.0.1:18295")
RECEIVER_HOST = os.environ.get("RECEIVER_HOST", "127.0.0.1")
SECRET = "e2e-secret-please-verify"

HOST_RAW: List[Dict[str, Any]] = []


def check(label: str, condition: bool, detail: str = "") -> bool:
    print("[%s] %s%s" % ("PASS" if condition else "FAIL", label, (" -> " + detail) if detail else ""))
    return condition


def start_host_receiver() -> ThreadingHTTPServer:
    """Bind an ephemeral port and record each delivery (raw bytes + headers)."""

    class HostReceiver(BaseHTTPRequestHandler):
        def do_POST(self):
            n = int(self.headers.get("Content-Length", 0))
            raw = self.rfile.read(n)
            # Header names arrive lowercased on the wire (reqwest); normalise the
            # keys so lookups never depend on the case the sender happened to use.
            headers = {key.lower(): value for key, value in self.headers.items()}
            HOST_RAW.append({"raw": raw, "headers": headers})
            self.send_response(200)
            self.end_headers()
            self.wfile.write(b'{"ok":true}')

        def log_message(self, *a):
            pass

    srv = ThreadingHTTPServer(("0.0.0.0", 0), HostReceiver)
    threading.Thread(target=srv.serve_forever, daemon=True).start()
    return srv


def main() -> int:
    failures = 0
    hub = EventHubClient(HUB)

    health = hub.health()
    failures += not check("GET /health 200 ok:true",
                          health.status == 200 and health.body.get("ok") is True, repr(health.body))
    print("hub version:", health.body.get("version"))

    topic = "sdk-e2e-%d" % int(time.time())
    created = hub.create_topic(topic, description="sdk python e2e")
    failures += not check("POST /topics -> 201",
                          created.status == 201 and created.body["name"] == topic, repr(created.body))

    topics = hub.list_topics()
    failures += not check("GET /topics contains it",
                          topics.status == 200 and any(t["name"] == topic for t in topics.body))

    # ---- receiver ----
    srv = start_host_receiver()
    port = srv.server_address[1]
    receiver_url = "http://%s:%d/hook" % (RECEIVER_HOST, port)
    print("host receiver on", receiver_url)

    sub = hub.create_subscriber(topic, "e2e-webhook", url=receiver_url,
                                secret=SECRET, max_attempts=3, backoff_ms=200)
    failures += not check("POST /topics/{t}/subscribers -> 201",
                          sub.status == 201 and sub.body["url"] == receiver_url, repr(sub.body))

    payload = {"kind": "order.created", "order_id": 12345}
    pub = hub.publish_event(topic, payload)
    failures += not check("POST /events/{t} -> 202",
                          pub.status == 202 and pub.body["duplicado"] is False, repr(pub.body))
    print("event_id=%s deliveries_created=%s duplicado=%s"
          % (pub.body.get("id"), pub.body.get("deliveries_created"), pub.body.get("duplicado")))

    # ---- wait for the delivery (~500ms dispatch tick, retries may take longer) ----
    record: Optional[Dict[str, Any]] = None
    raw_body: Optional[bytes] = None
    sig_header = ""
    deadline = time.time() + 15
    while time.time() < deadline:
        for cand in HOST_RAW:
            try:
                if json.loads(cand["raw"]) == payload:
                    record = cand
                    raw_body = cand["raw"]
                    sig_header = cand["headers"].get("x-event-hub-signature", "")
                    break
            except ValueError:
                continue
        if record is not None:
            break
        time.sleep(0.2)
    srv.shutdown()

    failures += not check("delivery reached the receiver", record is not None)
    if record:
        print("delivery headers: X-Event-Hub-Event=%s X-Event-Hub-Attempt=%s X-Event-Hub-Signature=%s"
              % (record["headers"].get("x-event-hub-event"),
                 record["headers"].get("x-event-hub-attempt"), sig_header))
        print("delivery raw body:", raw_body.decode("utf-8", "replace"))
        failures += not check("verify_delivery_signature(secret, raw_body, header) is True",
                              verify_delivery_signature(SECRET, raw_body, sig_header) is True,
                              "header=%s" % sig_header)
        failures += not check("verify_delivery_signature rejects wrong secret",
                              verify_delivery_signature("wrong-secret", raw_body, sig_header) is False)
        failures += not check("delivered body matches published payload", json.loads(raw_body) == payload)

    # ---- idempotency: the client sends the English X-Idempotency header ----
    key = "idem-correct-%d" % int(time.time())
    r1 = hub.publish_event(topic, {"n": 1}, idempotency_key=key)
    r2 = hub.publish_event(topic, {"n": 1}, idempotency_key=key)
    print("X-Idempotency 1st:", r1.status, r1.body)
    print("X-Idempotency 2nd:", r2.status, r2.body)
    failures += not check("X-Idempotency dedupes (2nd -> 200 duplicado=true, same id)",
                          r1.status == 202 and r1.body["duplicado"] is False
                          and r2.status == 200 and r2.body["duplicado"] is True
                          and r2.body["id"] == r1.body["id"], "r2=%s" % r2.body)

    # ---- idempotency: legacy Portuguese alias still de-dupes raw producers ----
    legacy_key = "idem-legacy-%d" % int(time.time())
    legacy_body = json.dumps({"n": 2}).encode()
    legacy_headers = {"Content-Type": "application/json", LEGACY_IDEMPOTENCY_HEADER: legacy_key}
    legacy_url = "%s/events/%s" % (HUB.rstrip("/"), topic)

    def raw_post(url: str, data: bytes, headers: Dict[str, str]) -> Any:
        req = urllib.request.Request(url, data=data, method="POST")
        for name, value in headers.items():
            req.add_header(name, value)
        try:
            with urllib.request.urlopen(req, timeout=10) as resp:
                return resp.status, json.loads(resp.read())
        except urllib.error.HTTPError as exc:
            return exc.code, json.loads(exc.read())

    l1_status, l1_body = raw_post(legacy_url, legacy_body, legacy_headers)
    l2_status, l2_body = raw_post(legacy_url, legacy_body, legacy_headers)
    print("X-Idempotencia 1st:", l1_status, l1_body)
    print("X-Idempotencia 2nd:", l2_status, l2_body)
    failures += not check("X-Idempotencia legacy alias dedupes (2nd -> duplicado=true)",
                          l1_status == 202 and l1_body["duplicado"] is False
                          and l2_status == 200 and l2_body["duplicado"] is True
                          and l2_body["id"] == l1_body["id"], "l2=%s" % l2_body)

    # ---- idempotency: different keys stay distinct ----
    distinct_a = "idem-distinct-a-%d" % int(time.time())
    distinct_b = "idem-distinct-b-%d" % int(time.time())
    d1 = hub.publish_event(topic, {"n": 3}, idempotency_key=distinct_a)
    d2 = hub.publish_event(topic, {"n": 3}, idempotency_key=distinct_b)
    print("distinct keys:", d1.body, d2.body)
    failures += not check("different keys -> both duplicado=false, different ids",
                          d1.status == 202 and d1.body["duplicado"] is False
                          and d2.status == 202 and d2.body["duplicado"] is False
                          and d1.body["id"] != d2.body["id"],
                          "d1=%s d2=%s" % (d1.body, d2.body))

    # ---- error path + observability ----
    missing = hub.publish_event("does-not-exist-%d" % int(time.time()), {"x": 1})
    failures += not check("POST /events/{unknown} -> 404 topic not_found",
                          missing.status == 404 and missing.body.get("error") == "topic not_found",
                          repr(missing.body))

    deliveries = hub.list_deliveries(topic=topic, limite=10)
    failures += not check("GET /deliveries?topic= -> 200 list",
                          deliveries.status == 200 and isinstance(deliveries.body, list))

    metrics = hub.metrics()
    failures += not check("GET /metrics -> 200",
                          metrics.status == 200 and "events_total" in metrics.body,
                          "events_total=%s"
                          % (metrics.body.get("events_total") if isinstance(metrics.body, dict) else None))

    print("\nRESULT: %d failures" % failures)
    return 1 if failures else 0


if __name__ == "__main__":
    raise SystemExit(main())
