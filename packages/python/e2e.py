#!/usr/bin/env python3
"""Real end-to-end test of the event-hub Python client against a live hub.

Proves, with real HTTP and no mocks:
  1. create_topic / list_topics
  2. create_subscriber (webhook) pointing at a receiver
  3. publish_event -> the hub actually delivers to the receiver
  4. the delivery signature validates via verify_delivery_signature
  5. idempotency: `X-Idempotencia` dedupes (2nd POST -> duplicado=true);
     `X-Idempotency` is silently ignored (both POSTs -> duplicado=false)
  6. health / metrics / list_deliveries / 404 on unknown topic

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
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from typing import Any, Dict, List, Optional

try:
    from event_hub import EventHubClient, verify_delivery_signature
except ModuleNotFoundError:  # runnable straight from a checkout: python packages/python/e2e.py
    sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), "src"))
    from event_hub import EventHubClient, verify_delivery_signature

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

    # ---- idempotency: correct header ----
    key = "idem-correct-%d" % int(time.time())
    r1 = hub.publish_event(topic, {"n": 1}, idempotency_key=key)
    r2 = hub.publish_event(topic, {"n": 1}, idempotency_key=key)
    print("X-Idempotencia 1st:", r1.status, r1.body)
    print("X-Idempotencia 2nd:", r2.status, r2.body)
    failures += not check("X-Idempotencia dedupes (2nd -> duplicado=true)",
                          r1.status == 202 and r1.body["duplicado"] is False
                          and r2.status == 200 and r2.body["duplicado"] is True, "r2=%s" % r2.body)

    # ---- idempotency: wrong header (silently ignored) ----
    wrong_key = "idem-wrong-%d" % int(time.time())
    hdrs = {"Content-Type": "application/json", "X-Idempotency": wrong_key}
    body = json.dumps({"n": 2}).encode()
    w1 = hub.request("POST", "/events/%s" % topic, body=body, headers=hdrs)
    w2 = hub.request("POST", "/events/%s" % topic, body=body, headers=hdrs)
    print("X-Idempotency 1st:", w1.status, w1.body)
    print("X-Idempotency 2nd:", w2.status, w2.body)
    failures += not check("X-Idempotency is IGNORED (both -> duplicado=false)",
                          w1.body["duplicado"] is False and w2.body["duplicado"] is False, "w2=%s" % w2.body)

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
