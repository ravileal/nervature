import { createHmac, timingSafeEqual } from 'node:crypto';
import { SIGNATURE_PREFIX } from './headers.js';

/**
 * Computes the signature event-hub would put on a delivery for `rawBody` with
 * `secret`: HMAC-SHA256 over the EXACT raw bytes, hex-encoded, prefixed with
 * `sha256=`. Mirrors `sign()` in src/signature.rs.
 *
 * Useful for producers that sign inbound events (`X-Signature` on publish) and
 * for consumers that want to verify a delivery by recomputing it. Accepts
 * `string | Uint8Array` (a Node `Buffer` is a `Uint8Array`) so the emitted .d.ts
 * does not require consumers to have @types/node.
 */
export function signPayload(secret: string | Uint8Array, rawBody: string | Uint8Array): string {
  const mac = createHmac('sha256', secret);
  mac.update(rawBody);
  return SIGNATURE_PREFIX + mac.digest('hex');
}

/**
 * Alias of {@link signPayload} kept for the delivery-oriented call sites.
 *
 * @deprecated Use {@link signPayload}; this is the same function.
 */
export const computeDeliverySignature = signPayload;

const HEX_64 = /^[0-9a-f]{64}$/i;

/**
 * Verifies the `X-Event-Hub-Signature` header of a delivery against the raw
 * request body and the subscriber secret, in constant time.
 *
 * Pass the RAW body exactly as received (string or bytes) — re-serializing
 * parsed JSON will change the bytes and fail verification.
 *
 * Returns false (never throws) for a missing header, a wrong prefix, a
 * malformed hex digest, or a length mismatch, so it is safe to call directly
 * on untrusted input.
 */
export function verifyDeliverySignature(
  secret: string | Uint8Array,
  rawBody: string | Uint8Array,
  header: string | null | undefined,
): boolean {
  if (typeof header !== 'string' || header.length === 0) return false;
  if (!header.startsWith(SIGNATURE_PREFIX)) return false;

  const hex = header.slice(SIGNATURE_PREFIX.length);
  if (!HEX_64.test(hex)) return false;

  const expected = createHmac('sha256', secret).update(rawBody).digest();
  const received = Buffer.from(hex, 'hex');
  if (expected.length !== received.length) return false;

  return timingSafeEqual(expected, received);
}
