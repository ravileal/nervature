"""HMAC-SHA256 signing helpers for event-hub.

Two distinct signatures exist in event-hub:

* **Ingest signature** (``X-Signature`` on ``POST /events/{topic}``): only used when the
  hub is started with ``--hmac-secret``. Same algorithm/format as below.
* **Delivery signature** (``X-Event-Hub-Signature`` on the HTTP request the hub makes to a
  subscriber): HMAC-SHA256 of the *raw* request body with the subscriber's secret.

Both use the same wire format: ``sha256=<hex lowercase digest>``.
"""

from __future__ import annotations

import hashlib
import hmac
from typing import Union

__all__ = ["SIGNATURE_PREFIX", "sign", "verify_delivery_signature"]

SIGNATURE_PREFIX = "sha256="

BytesLike = Union[bytes, bytearray, str]


def _as_bytes(value: BytesLike) -> bytes:
    if isinstance(value, str):
        return value.encode("utf-8")
    return bytes(value)


def sign(secret: BytesLike, body: BytesLike) -> str:
    """Return ``sha256=<hex>`` = HMAC-SHA256(secret, body)."""
    digest = hmac.new(_as_bytes(secret), _as_bytes(body), hashlib.sha256).hexdigest()
    return SIGNATURE_PREFIX + digest


def verify_delivery_signature(secret: BytesLike, raw_body: BytesLike, header: str) -> bool:
    """Constant-time verification of a delivery signature header.

    ``header`` is the raw value of ``X-Event-Hub-Signature`` (e.g. ``"sha256=ab12..."``).
    ``raw_body`` MUST be the exact bytes received on the wire — re-serialising JSON would
    change whitespace/key order and break the HMAC.
    """
    if not header or not isinstance(header, str):
        return False
    if not header.startswith(SIGNATURE_PREFIX):
        return False
    provided = header[len(SIGNATURE_PREFIX) :]
    expected = hmac.new(
        _as_bytes(secret), _as_bytes(raw_body), hashlib.sha256
    ).hexdigest()
    return hmac.compare_digest(expected, provided)
