"""event-hub — zero-dependency Python client.

    from event_hub import EventHubClient, verify_delivery_signature

    hub = EventHubClient("http://localhost:18295")
    hub.create_topic("orders")
    hub.create_subscriber("orders", "billing", url="http://localhost:9000/hook", secret="s3cr3t")
    hub.publish_event("orders", {"id": 1}, idempotency_key="order-1")

    # in your webhook receiver:
    ok = verify_delivery_signature(secret, raw_body, request.headers["X-Event-Hub-Signature"])
"""

from .client import (
    IDEMPOTENCY_HEADER,
    LEGACY_IDEMPOTENCY_HEADER,
    EventHubClient,
    EventHubError,
    HTTPError,
    Response,
)
from .signature import SIGNATURE_PREFIX, sign, verify_delivery_signature

__version__ = "0.0.0"

__all__ = [
    "EventHubClient",
    "EventHubError",
    "HTTPError",
    "Response",
    "IDEMPOTENCY_HEADER",
    "LEGACY_IDEMPOTENCY_HEADER",
    "SIGNATURE_PREFIX",
    "sign",
    "verify_delivery_signature",
    "__version__",
]
