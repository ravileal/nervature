// Contrato do SDK v0 contra um fake HTTP em processo com as formas da API do
// desenho/hub real. Estados medidos antes/durante/depois: entrega
// pending->delivering->delivered, run queued->running->succeeded, escopo
// aberto->teardown->fechado, com assercoes negativas (token fora de URL/erro,
// recurso fora do escopo nao registrado, timeout nomeado).
import assert from 'node:assert/strict';
import { mkdtempSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import path from 'node:path';
import { test } from 'node:test';

import {
  NervConnectError, NervDeliveryFailedError, NervHttpError, NervInvalidArgumentError,
  NervProtocolError, NervTimeoutError, ScopeClosedError, connect,
} from '../dist/index.js';
import { FAKE_TOKEN, VALID_TRACE_ID, startFakeHub } from './fake-hub.mjs';

function tokenFile(content = FAKE_TOKEN) {
  const dir = mkdtempSync(path.join(tmpdir(), 'nerv-sdk-test-'));
  const file = path.join(dir, 'mesh-token');
  writeFileSync(file, `${content}\n`);
  return file;
}

test('connect valida saude/schema e manda o token so no header', async () => {
  const fake = await startFakeHub();
  try {
    const nerv = await connect({ baseUrl: fake.baseUrl, tokenFile: tokenFile() });
    assert.equal(nerv.nodeInfo.version, '0.0.0-fake');
    assert.equal(nerv.nodeInfo.schemaSupported, 1);
    assert.equal(nerv.nodeInfo.baseUrl, fake.baseUrl);
    const meshReq = fake.requestsTo('/mesh/status')[0];
    assert.equal(meshReq.headers['x-mesh-token'], FAKE_TOKEN);
    for (const r of fake.state.requests) assert.ok(!r.url.includes(FAKE_TOKEN), 'token nunca na URL');
  } finally { await fake.close(); }
});

test('connect aceita NERV_TOKEN_FILE como padrao', async () => {
  const fake = await startFakeHub();
  const prev = process.env.NERV_TOKEN_FILE;
  process.env.NERV_TOKEN_FILE = tokenFile();
  try {
    const nerv = await connect({ baseUrl: fake.baseUrl });
    assert.equal(nerv.nodeInfo.schemaSupported, 1);
  } finally {
    if (prev === undefined) delete process.env.NERV_TOKEN_FILE; else process.env.NERV_TOKEN_FILE = prev;
    await fake.close();
  }
});

test('connect falha nomeado: schema incompativel, saude invalida e token file ausente', async () => {
  const badSchema = await startFakeHub({ schemaSupported: 2 });
  try {
    await assert.rejects(
      connect({ baseUrl: badSchema.baseUrl, tokenFile: tokenFile() }),
      (e) => e instanceof NervProtocolError && /schema/i.test(e.message) && e.message.includes('2') && !e.message.includes(FAKE_TOKEN),
    );
  } finally { await badSchema.close(); }

  const badHealth = await startFakeHub({ healthBody: { ok: false } });
  try {
    await assert.rejects(
      connect({ baseUrl: badHealth.baseUrl, tokenFile: tokenFile() }),
      (e) => e instanceof NervProtocolError,
    );
  } finally { await badHealth.close(); }

  const fake = await startFakeHub();
  try {
    await assert.rejects(
      connect({ baseUrl: fake.baseUrl, tokenFile: '/nao/existe/mesh-token' }),
      (e) => e instanceof NervConnectError && e.message.includes('/nao/existe/mesh-token'),
    );
  } finally { await fake.close(); }
});

test('publish + waitForDelivery atravessa pending->delivering->delivered', async () => {
  const fake = await startFakeHub();
  try {
    const nerv = await connect({ baseUrl: fake.baseUrl, tokenFile: tokenFile() });
    const evt = await nerv.events.publish('fake.topic', { hello: 'world' });
    assert.equal(evt.id, 1);
    assert.equal(evt.deliveriesCreated, 1);
    assert.equal(evt.duplicado, false);
    assert.deepEqual(fake.state.events[0].payload, { hello: 'world' });

    const delivery = await nerv.events.waitForDelivery(evt.id, { subscriber: 'fake-sub', timeoutMs: 5000, pollMs: 10 });
    assert.equal(delivery.status, 'delivered');
    assert.equal(delivery.event_id, evt.id);
    assert.equal(delivery.exit_code, 0);
    // Durante: o polling observou estados intermediarios antes do delivered.
    assert.ok(fake.requestsTo('/deliveries').length >= 3);
  } finally { await fake.close(); }
});

test('waitForDelivery permanente falha nomeado com evidencia, sem esperar o deadline', async () => {
  const fake = await startFakeHub({ deliveryMode: 'permanent' });
  try {
    const nerv = await connect({ baseUrl: fake.baseUrl, tokenFile: tokenFile() });
    const evt = await nerv.events.publish('fake.topic', {});
    await assert.rejects(
      nerv.events.waitForDelivery(evt.id, { timeoutMs: 30000, pollMs: 10 }),
      (e) => e instanceof NervDeliveryFailedError
        && e.resource.kind === 'delivery'
        && e.lastObserved.status === 'permanent_failure'
        && e.lastObserved.last_error.includes('boom'),
    );
  } finally { await fake.close(); }
});

test('waitForDelivery timeout: erro carrega ultimo estado, recurso e piso de poll', async () => {
  const fake = await startFakeHub({ deliveryMode: 'hang' });
  try {
    const nerv = await connect({ baseUrl: fake.baseUrl, tokenFile: tokenFile() });
    const evt = await nerv.events.publish('fake.topic', {});
    const before = fake.requestsTo('/deliveries').length;
    await assert.rejects(
      nerv.events.waitForDelivery(evt.id, { subscriber: 'fake-sub', timeoutMs: 330, pollMs: 1 }),
      (e) => e instanceof NervTimeoutError
        && e.resource.kind === 'delivery'
        && e.resource.id === String(evt.id)
        && e.timeoutMs === 330
        && Array.isArray(e.lastObserved)
        && e.lastObserved[0].status === 'pending',
    );
    const polls = fake.requestsTo('/deliveries').length - before;
    assert.ok(polls >= 2 && polls <= 6, `piso de poll respeitado (polls=${polls} em 330ms com pollMs=1)`);
  } finally { await fake.close(); }
});

test('waitForEvent encontra por predicado e nomeia timeout', async () => {
  const fake = await startFakeHub();
  try {
    const nerv = await connect({ baseUrl: fake.baseUrl, tokenFile: tokenFile() });
    const evt = await nerv.events.publish('fake.topic', { n: 1 });
    const found = await nerv.events.waitForEvent('fake.topic', (e) => e.id === evt.id, { timeoutMs: 3000, pollMs: 10 });
    assert.equal(found.topic, 'fake.topic');
    await assert.rejects(
      nerv.events.waitForEvent('fake.topic', (e) => e.id === 9999, { timeoutMs: 250, pollMs: 10 }),
      (e) => e instanceof NervTimeoutError && e.resource.kind === 'event' && e.resource.topic === 'fake.topic',
    );
  } finally { await fake.close(); }
});

test('waitRun atravessa queued->running->succeeded e nomeia timeout', async () => {
  const fake = await startFakeHub();
  try {
    const nerv = await connect({ baseUrl: fake.baseUrl, tokenFile: tokenFile() });
    const detail = await nerv.pipelines.waitRun(42, { timeoutMs: 5000, pollMs: 10 });
    assert.equal(detail.run.status, 'succeeded');
    assert.equal(detail.run.id, 42);
    assert.equal(detail.steps[0].name, 'stage-a');
    assert.equal(detail.steps[0].status, 'succeeded');
  } finally { await fake.close(); }

  const hanging = await startFakeHub({ runMode: 'hang' });
  try {
    const nerv = await connect({ baseUrl: hanging.baseUrl, tokenFile: tokenFile() });
    await assert.rejects(
      nerv.pipelines.waitRun(42, { timeoutMs: 300, pollMs: 10 }),
      (e) => e instanceof NervTimeoutError
        && e.resource.kind === 'pipeline-run'
        && e.lastObserved.run.status === 'running',
    );
  } finally { await hanging.close(); }
});

test('waitRun carrega progresso estruturado intermediario e final', async () => {
  const fake = await startFakeHub({ runProgress: true });
  try {
    const nerv = await connect({ baseUrl: fake.baseUrl, tokenFile: tokenFile() });
    const detail = await nerv.pipelines.waitRun(42, { timeoutMs: 5000, pollMs: 10 });
    assert.equal(detail.run.status, 'succeeded');
    const progress = detail.steps[0].progress;
    assert.ok(progress, 'progress presente no detalhe final');
    assert.equal(progress.total, 8);
    assert.equal(progress.completed, 8);
    assert.equal(progress.percent, 100);
    assert.equal(progress.done, true);
    assert.equal(progress.current, null);
    assert.equal(progress.last_completed, 'nginx healthy');
    assert.equal(progress.failed, null);
    // O polling atravessou os estados intermediarios antes do final.
    assert.ok(Array.isArray(fake.state.runProgressSnapshots), 'historico de snapshots servidos');
    const waiting = fake.state.runProgressSnapshots.find((p) => p.current && p.current.waiting);
    assert.ok(waiting, 'snapshot de espera intermediario observado');
    assert.equal(waiting.total, 8);
    assert.equal(waiting.completed, 4);
    assert.equal(waiting.percent, 50);
    assert.equal(waiting.current.name, 'vpn healthy');
    assert.equal(waiting.current.timeout_secs, 600);
    assert.equal(waiting.last_completed, 'vpn up');
    assert.equal(waiting.done, false);
  } finally { await fake.close(); }

  const hanging = await startFakeHub({ runMode: 'hang', runProgress: true });
  try {
    const nerv = await connect({ baseUrl: hanging.baseUrl, tokenFile: tokenFile() });
    await assert.rejects(
      nerv.pipelines.waitRun(42, { timeoutMs: 250, pollMs: 10 }),
      (e) => e instanceof NervTimeoutError
        && e.lastObserved.steps[0].progress.total === 8
        && e.lastObserved.steps[0].progress.completed === 4
        && e.lastObserved.steps[0].progress.percent === 50
        && e.lastObserved.steps[0].progress.current.name === 'vpn healthy'
        && e.lastObserved.steps[0].progress.current.waiting === true
        && e.lastObserved.steps[0].progress.current.timeout_secs === 600
        && e.lastObserved.steps[0].progress.last_completed === 'vpn up'
        && e.lastObserved.steps[0].progress.failed === null
        && e.lastObserved.steps[0].progress.done === false,
    );
  } finally { await hanging.close(); }
});

test('waitRun aceita detalhe antigo sem campo progress', async () => {
  const fake = await startFakeHub();
  try {
    const nerv = await connect({ baseUrl: fake.baseUrl, tokenFile: tokenFile() });
    const detail = await nerv.pipelines.waitRun(42, { timeoutMs: 5000, pollMs: 10 });
    assert.equal(detail.run.status, 'succeeded');
    assert.equal(detail.steps[0].name, 'stage-a');
    assert.equal(detail.steps[0].progress, undefined);
  } finally { await fake.close(); }
});

test('traces.get devolve spans tipados; id invalido e 401 nomeados sem vazar token', async () => {
  const fake = await startFakeHub();
  try {
    const nerv = await connect({ baseUrl: fake.baseUrl, tokenFile: tokenFile() });
    const trace = await nerv.traces.get(VALID_TRACE_ID);
    assert.equal(trace.trace_id, VALID_TRACE_ID);
    assert.equal(trace.otel_enabled, true);
    assert.equal(trace.spans[0].name, 'fake-span');
    await assert.rejects(
      nerv.traces.get('XYZ'),
      (e) => e instanceof NervInvalidArgumentError,
    );
    const wrong = await connect({ baseUrl: fake.baseUrl, tokenFile: tokenFile('token-errado') });
    await assert.rejects(
      wrong.traces.get(VALID_TRACE_ID),
      (e) => e instanceof NervHttpError && e.status === 401 && !e.message.includes('token-errado'),
    );
  } finally { await fake.close(); }
});

test('scope registra so o que criou, teardown idempotente e operacao pos-teardown falha nomeada', async () => {
  const fake = await startFakeHub();
  try {
    const nerv = await connect({ baseUrl: fake.baseUrl, tokenFile: tokenFile() });
    const scope = await nerv.scope({ node: 'fake-node', name: 'e2e-escopo' });
    assert.equal(scope.closed, false);

    const scoped = await scope.events.publish('fake.topic', { scoped: true });
    const root = await nerv.events.publish('fake.topic', { root: true });
    // Correlacao: header de escopo so no publish via scope.
    assert.equal(fake.state.events[0].headers['x-nerv-test-scope'], 'fake-node/e2e-escopo');
    assert.equal(fake.state.events[1].headers['x-nerv-test-scope'], undefined);

    const drained = await scope.events.waitForDelivery(scoped.id, { subscriber: 'fake-sub', timeoutMs: 5000, pollMs: 10 });
    assert.equal(drained.status, 'delivered');

    const report1 = await scope.teardown();
    assert.deepEqual(report1.createdEventIds, [scoped.id]);
    assert.equal(report1.alreadyTornDown, false);
    assert.equal(scope.closed, true);

    const report2 = await scope.teardown();
    assert.equal(report2.alreadyTornDown, true);
    assert.deepEqual(report2.createdEventIds, [scoped.id]);

    await assert.rejects(
      scope.events.publish('fake.topic', {}),
      (e) => e instanceof ScopeClosedError,
    );
    // Negativa: o evento do root nao entrou no registro do escopo.
    assert.ok(!report1.createdEventIds.includes(root.id));
  } finally { await fake.close(); }
});
