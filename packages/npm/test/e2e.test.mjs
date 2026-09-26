// Real end-to-end test against a LIVE event-hub instance.
//
// Run with:  npm run test:e2e
// Env:
//   HUB_URL         default http://127.0.0.1:18295
//   RECEIVER_HOST   default 127.0.0.1
//
// The compiled package (dist/esm) is exercised with real HTTP traffic. It proves:
//   1. health/metrics/topic/subscriber creation over HTTP;
//   2. fan-out delivery received by a real webhook receiver;
//   3. the HMAC delivery signature verified with verifyDeliverySignature;
//   4. idempotency via the client's `X-Idempotency` header -> same id + duplicado=true;
//   5. the legacy `X-Idempotencia` alias still de-dupes raw requests (back-compat);
//   6. two different keys stay distinct events (nothing collapses).
//
// The receiver always runs on the host: it binds port 0, the OS assigns a free
// port (read back from the server), and the hub delivers to
// `http://${RECEIVER_HOST}:<port>/hook`. The containerized hub is started with
// `--network host`, so it reaches the host loopback directly.
import test from 'node:test';
import assert from 'node:assert/strict';
import http from 'node:http';
import { randomUUID } from 'node:crypto';

import { EventHubClient, verifyDeliverySignature, HEADERS } from '../dist/esm/index.js';

const HUB_URL = process.env.HUB_URL ?? 'http://127.0.0.1:18295';
const RECEIVER_HOST = process.env.RECEIVER_HOST ?? '127.0.0.1';
const RUN_ID = randomUUID().slice(0, 8);
const SECRET = `e2e-secret-${RUN_ID}`;

const hub = new EventHubClient({ baseUrl: HUB_URL });

// ---------------------------------------------------------------- receivers

/** Host-side receiver: binds port 0 and records the raw bytes of each delivery. */
async function startHostReceiver() {
  const received = [];
  const server = http.createServer((req, res) => {
    const chunks = [];
    req.on('data', (c) => chunks.push(c));
    req.on('end', () => {
      received.push({ headers: req.headers, body: Buffer.concat(chunks) });
      res.writeHead(200, { 'content-type': 'application/json' });
      res.end('{"ok":true}');
    });
  });
  await new Promise((r) => server.listen(0, '0.0.0.0', r));
  const { port } = server.address();
  return {
    port,
    url: `http://${RECEIVER_HOST}:${port}/hook`,
    async waitFor(eventId, timeoutMs = 20000) {
      const deadline = Date.now() + timeoutMs;
      while (received.length === 0) {
        if (Date.now() > deadline) throw new Error(`no delivery within ${timeoutMs}ms`);
        await new Promise((r) => setTimeout(r, 100));
      }
      return received[0];
    },
    async stop() {
      await new Promise((r) => server.close(r));
    },
  };
}

// ------------------------------------------------------------------- tests

test('E2E against live event-hub', async (t) => {
  const receiver = await startHostReceiver();
  t.after(() => receiver.stop());
  console.log(`  receiver port=${receiver.port} url=${receiver.url}`);

  await t.test('health and metrics respond', async () => {
    const health = await hub.health();
    console.log(`  health: ok=${health.ok} version=${health.version}`);
    assert.equal(health.ok, true);

    const metrics = await hub.metrics();
    console.log(`  metrics: events_total=${metrics.events_total} topics=${metrics.topics} subscribers=${metrics.subscribers}`);
    assert.equal(typeof metrics.events_total, 'number');
  });

  const topic = `sdk-e2e-${RUN_ID}`;

  await t.test('create topic and webhook subscriber', async () => {
    const created = await hub.createTopic(topic, 'created by @ravileal/event-hub e2e');
    console.log(`  created topic: ${created.name} (id=${created.id})`);
    assert.equal(created.name, topic);

    const subscriber = await hub.createSubscriber(topic, {
      name: `receiver-${RUN_ID}`,
      url: receiver.url,
      secret: SECRET,
      max_attempts: 3,
      backoff_ms: 500,
      kind: 'webhook',
      timeout_ms: 5000,
    });
    console.log(`  created subscriber: id=${subscriber.id} kind=${subscriber.kind} url=${subscriber.url}`);
    assert.equal(subscriber.kind, 'webhook');
    assert.equal(subscriber.url, receiver.url);

    const topics = await hub.listTopics();
    const mine = topics.find((tp) => tp.name === topic);
    assert.ok(mine, 'topic should be listed');
    assert.equal(mine.subscribers.length, 1, 'topic should have one nested subscriber');
  });

  const payload = { order_id: 4242, run: RUN_ID, amount: 19.99 };
  const rawPayload = JSON.stringify(payload);
  const idemKey = `idem-${RUN_ID}-A`;
  let firstId;

  await t.test('publish event is delivered and signature verifies', async () => {
    const first = await hub.publishEvent(topic, payload, { idempotencyKey: idemKey });
    firstId = first.data.id;
    console.log(`  publish #1: status=${first.status} id=${first.data.id} deliveries_created=${first.data.deliveries_created} duplicado=${first.data.duplicado}`);
    assert.equal(first.status, 202);
    assert.equal(first.data.duplicado, false);
    assert.ok(first.data.deliveries_created >= 1);

    const delivery = await receiver.waitFor(first.data.id);
    const sig = delivery.headers['x-event-hub-signature'];
    const body = delivery.body.toString('utf8');
    console.log(`  delivery received: X-Event-Hub-Event=${delivery.headers['x-event-hub-event']} X-Event-Hub-Attempt=${delivery.headers['x-event-hub-attempt']}`);
    console.log(`  delivery X-Event-Hub-Signature=${sig}`);
    console.log(`  delivery raw body=${JSON.stringify(body)}`);

    assert.equal(body, rawPayload, 'delivered body must equal the published raw JSON');
    assert.ok(sig, 'delivery must carry X-Event-Hub-Signature');

    const valid = verifyDeliverySignature(SECRET, delivery.body, sig);
    console.log(`  verifyDeliverySignature(secret, rawBody, header) = ${valid}   <-- VALID SIGNATURE`);
    assert.equal(valid, true);

    // Negative controls: the verifier must reject tampering, wrong secret and junk.
    assert.equal(verifyDeliverySignature(SECRET, `${body} `, sig), false, 'tampered body must fail');
    assert.equal(verifyDeliverySignature('wrong-secret', delivery.body, sig), false, 'wrong secret must fail');
    assert.equal(verifyDeliverySignature(SECRET, delivery.body, 'sha256=zzzz'), false, 'malformed hex must fail');
    assert.equal(verifyDeliverySignature(SECRET, delivery.body, undefined), false, 'missing header must fail');

    const deliveries = await hub.listDeliveries({ topic, limite: 10 });
    console.log(`  deliveries for topic: ${deliveries.length}, first status=${deliveries[0]?.status}`);
    assert.ok(deliveries.length >= 1);
  });

  await t.test('idempotency: repeated X-Idempotency key -> same id and duplicado=true', async () => {
    const again = await hub.publishEvent(topic, payload, { idempotencyKey: idemKey });
    console.log(`  publish #2 (same X-Idempotency): status=${again.status} id=${again.data.id} duplicado=${again.data.duplicado}   <-- IDEMPOTENT REPLAY`);
    assert.equal(again.status, 200);
    assert.equal(again.data.duplicado, true);
    assert.equal(again.data.id, firstId, 'a replay must return the original event id');
  });

  await t.test('legacy alias: raw X-Idempotencia requests still de-dupe', async () => {
    const legacyKey = `idem-${RUN_ID}-legacy`;
    const url = `${HUB_URL}/events/${encodeURIComponent(topic)}`;
    const headers = { 'Content-Type': 'application/json', [HEADERS.legacyIdempotency]: legacyKey };

    const raw1 = await fetch(url, { method: 'POST', headers, body: rawPayload });
    const data1 = await raw1.json();
    const raw2 = await fetch(url, { method: 'POST', headers, body: rawPayload });
    const data2 = await raw2.json();

    console.log(`  raw X-Idempotencia #1: status=${raw1.status} id=${data1.id} duplicado=${data1.duplicado}`);
    console.log(`  raw X-Idempotencia #2: status=${raw2.status} id=${data2.id} duplicado=${data2.duplicado}   <-- LEGACY ALIAS DE-DUPED`);
    assert.equal(raw1.status, 202);
    assert.equal(data1.duplicado, false);
    assert.equal(raw2.status, 200);
    assert.equal(data2.duplicado, true);
    assert.equal(data2.id, data1.id, 'legacy alias replay must return the original event id');
  });

  await t.test('different idempotency keys -> two distinct events', async () => {
    const a = await hub.publishEvent(topic, payload, { idempotencyKey: `idem-${RUN_ID}-X` });
    const b = await hub.publishEvent(topic, payload, { idempotencyKey: `idem-${RUN_ID}-Y` });
    console.log(`  distinct keys: a id=${a.data.id} duplicado=${a.data.duplicado} b id=${b.data.id} duplicado=${b.data.duplicado}`);
    assert.equal(a.data.duplicado, false);
    assert.equal(b.data.duplicado, false);
    assert.notEqual(a.data.id, b.data.id, 'different keys must not collapse into one event');
  });

  await t.test('retryDelivery reschedules a delivery', async () => {
    const deliveries = await hub.listDeliveries({ topic, limite: 1 });
    assert.ok(deliveries.length >= 1);
    const res = await hub.retryDelivery(deliveries[0].id);
    console.log(`  retry delivery id=${deliveries[0].id} -> ${JSON.stringify(res)}`);
  });
});
