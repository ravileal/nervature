/**
 * Canonical HTTP header names used by event-hub.
 *
 * IMPORTANT GOTCHA (confirmed against src/api.rs): the inbound idempotency
 * header is `X-Idempotencia` — WITHOUT the trailing "y". The README documents
 * `X-Idempotency`, which the hub never reads; requests carrying it are accepted
 * as if no idempotency key had been sent (duplicado is always false).
 */
export const HEADERS = {
  /** Inbound: idempotency key actually read by the hub. */
  idempotency: 'X-Idempotencia',
  /** Inbound: the name the README documents by mistake — silently ignored. */
  idempotencyReadmeGotcha: 'X-Idempotency',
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
