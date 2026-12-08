# @ravileal/nervature

TypeScript client for [Nervature](https://github.com/ravileal/nervature) — the webhook
fan-out hub (topics → subscribers → events → retries/deliveries).

The former `@ravileal/event-hub` package is deprecated and re-exports this exact API.

- **Zero runtime dependencies** — native `fetch` (Node >= 18) and `node:crypto` only.
- **ESM + CJS + type declarations**.
- **Timing-safe HMAC delivery-signature verification**.

The package version matches the hub/image version (`ghcr.io/ravileal/nervature`).
Because versions move together, the client sends the English `X-Idempotency`
header that hubs since 1.1.0 read; a hub older than 1.1.0 ignores it.

## Install

```bash
npm install @ravileal/nervature
```

## Publish an event

```ts
import { EventHubClient } from '@ravileal/nervature';

const hub = new EventHubClient({ baseUrl: 'http://127.0.0.1:18295' });

await hub.createTopic('orders');
await hub.createSubscriber('orders', {
  name: 'billing',
  url: 'http://billing.internal/hooks/orders',
  secret: process.env.HUB_SECRET, // signs deliveries hub -> you
  kind: 'webhook',
});

// 202 for a fresh event, 200 when the idempotency key was already used.
const { status, data } = await hub.publishEvent('orders', { id: 1 }, { idempotencyKey: 'order-1' });
console.log(status, data.duplicado);
```

Use `signPayload(secret, rawBody)` if you need to sign the exact bytes you send
(the hub's `X-Signature` on publish, or a delivery you replay).

## Verify an incoming delivery

Pass the **raw** body exactly as received; re-serializing parsed JSON changes the
bytes and fails verification.

```ts
import { verifyDeliverySignature, HEADERS } from '@ravileal/nervature';

// Express-style; the raw bytes matter, so use express.raw({ type: '*/*' }).
app.post('/hooks/orders', express.raw({ type: '*/*' }), (req, res) => {
  const ok = verifyDeliverySignature(
    process.env.HUB_SECRET!,
    req.body,                            // Buffer = raw bytes
    req.get(HEADERS.deliverySignature),  // X-Event-Hub-Signature
  );
  if (!ok) return res.sendStatus(401);
  res.sendStatus(200);
});
```

`verifyDeliverySignature` returns `false` (never throws) for a missing header, a
wrong `sha256=` prefix, malformed hex or a length mismatch, and compares in
constant time.

## Notes

- The hub reads the idempotency header **`X-Idempotency`** (English) since 1.1.0 and
  falls back to the legacy **`X-Idempotencia`**. `HEADERS.idempotency` and
  `{ idempotencyKey }` send the English name; `HEADERS.legacyIdempotency` exposes the
  alias the hub still accepts for old producers.
- Deliveries carry `X-Event-Hub-Event`, `X-Event-Hub-Attempt` and
  `X-Event-Hub-Signature` (`sha256=<hex>` = HMAC-SHA256(raw body, subscriber secret)).

## License

MIT
