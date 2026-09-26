/**
 * Canonical HTTP header names used by event-hub.
 *
 * Since hub 1.1.0 (src/api.rs) the inbound idempotency header is the English
 * `X-Idempotency`. The hub still falls back to the legacy Portuguese
 * `X-Idempotencia` for old producers, but new code should always send the
 * English name.
 */
export const HEADERS = {
  /** Inbound: idempotency key read by the hub (English, since hub 1.1.0). */
  idempotency: 'X-Idempotency',
  /**
   * Inbound: legacy Portuguese alias, still accepted by the hub for old
   * producers; do not send it from new code.
   */
  legacyIdempotency: 'X-Idempotencia',
  /** Inbound: `sha256=<hex>`, only checked when the hub has --hmac-secret. */
  signature: 'X-Signature',
  /** Delivery (hub -> consumer): event id. */
  deliveryEvent: 'X-Event-Hub-Event',
  /** Delivery: attempt number, 1-based. */
  deliveryAttempt: 'X-Event-Hub-Attempt',
  /** Delivery: `sha256=<hex>` HMAC-SHA256 of the raw body with the subscriber secret. */
  deliverySignature: 'X-Event-Hub-Signature',
} as const;

/** Prefix every signature emitted/consumed by event-hub carries. */
export const SIGNATURE_PREFIX = 'sha256=';

export type HeaderName = (typeof HEADERS)[keyof typeof HEADERS];
