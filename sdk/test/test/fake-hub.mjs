// Fake HTTP do hub para os testes do SDK: servidor node em processo com as
// formas da API real do nervature (GET /health, GET /mesh/status,
// POST /events/{topic}, GET /deliveries, GET /flow, GET /pipeline-runs/{id},
// GET /trace/{trace_id}/spans). Nenhum container, nenhum hub real.
import { createServer } from 'node:http';

export const FAKE_TOKEN = 'segredo-teste';
export const VALID_TRACE_ID = 'a'.repeat(32);

export async function startFakeHub(options = {}) {
  const state = {
    requests: [],
    events: [],
    deliveries: [],
    nextEventId: 0,
    deliveryMode: options.deliveryMode || 'delivered', // delivered | permanent | hang
    runMode: options.runMode || 'succeeded', // succeeded | hang
    runProgress: options.runProgress === true,
    runProgressSnapshots: [],
    runPolls: 0,
    schemaSupported: options.schemaSupported ?? 1,
    healthBody: options.healthBody ?? { ok: true, version: '0.0.0-fake' },
    spansToken: options.spansToken ?? FAKE_TOKEN,
    deliveryPolls: new Map(),
  };

  const deliveryPlan = (polls) => {
    if (state.deliveryMode === 'hang') return 'pending';
    if (state.deliveryMode === 'permanent') return polls >= 2 ? 'permanent_failure' : 'pending';
    const seq = ['pending', 'delivering', 'delivered'];
    return seq[Math.min(Math.max(polls - 1, 0), seq.length - 1)];
  };

  const server = createServer((req, res) => {
    const url = new URL(req.url, 'http://fake-hub');
    state.requests.push({ method: req.method, url: req.url, headers: { ...req.headers } });
    const send = (status, body) => {
      res.writeHead(status, { 'content-type': 'application/json' });
      res.end(JSON.stringify(body));
    };

    if (req.method === 'GET' && url.pathname === '/health') return send(200, state.healthBody);

    if (req.method === 'GET' && url.pathname === '/mesh/status') {
      return send(200, { schema_supported: state.schemaSupported, node: { id: 'fake-node' }, peers: [] });
    }

    const evMatch = url.pathname.match(/^\/events\/(.+)$/);
    if (req.method === 'POST' && evMatch) {
      let raw = '';
      req.on('data', (c) => { raw += c; });
      req.on('end', () => {
        let payload = null;
        try { payload = JSON.parse(raw); } catch { payload = raw; }
        const id = ++state.nextEventId;
        const delivery = {
          id: id * 10, event_id: id, subscriber_id: 1, status: 'pending', attempts: 0,
          next_attempt_at: null, last_error: null, created_at: '2026-01-01T00:00:00Z',
          updated_at: '2026-01-01T00:00:00Z', topic: decodeURIComponent(evMatch[1]),
          subscriber: 'fake-sub', url: null, kind: 'command', exit_code: null, output: null,
        };
        state.events.push({ id, topic: delivery.topic, payload, headers: { ...req.headers }, delivery });
        state.deliveries.push(delivery);
        send(202, { id, deliveries_created: 1, duplicado: false });
      });
      return;
    }

    if (req.method === 'GET' && url.pathname === '/deliveries') {
      for (const d of state.deliveries) {
        if (d.status === 'delivered' || d.status === 'permanent_failure') continue;
        const polls = (state.deliveryPolls.get(d.id) || 0) + 1;
        state.deliveryPolls.set(d.id, polls);
        d.status = deliveryPlan(polls);
        if (d.status === 'delivered') { d.attempts = 1; d.exit_code = 0; d.output = 'ok'; }
        if (d.status === 'permanent_failure') d.last_error = 'boom permanente';
      }
      let rows = state.deliveries;
      const status = url.searchParams.get('status');
      const topic = url.searchParams.get('topic');
      if (status) rows = rows.filter((r) => r.status === status);
      if (topic) rows = rows.filter((r) => r.topic === topic);
      const limite = Math.min(Math.max(Number(url.searchParams.get('limite') || '50'), 1), 1000);
      return send(200, rows.slice(0, limite));
    }

    if (req.method === 'GET' && url.pathname === '/flow') {
      const topic = url.searchParams.get('topic');
      const perTopic = Math.min(Math.max(Number(url.searchParams.get('per_topic') || '3'), 1), 20);
      let evs = state.events.filter((e) => !topic || e.topic === topic).slice(-perTopic);
      return send(200, {
        per_topic: perTopic,
        events_total: evs.length,
        events: evs.map((e) => ({
          id: e.id, topic: e.topic, received_em: '2026-01-01T00:00:00Z',
          source: { kind: 'http', name: null }, cause: null,
          deliveries: [{
            id: e.delivery.id, subscriber: e.delivery.subscriber, kind: 'command',
            status: e.delivery.status, attempts: e.delivery.attempts, ms: null,
            exit_code: e.delivery.exit_code,
          }],
        })),
      });
    }

    const runMatch = url.pathname.match(/^\/pipeline-runs\/(\d+)$/);
    if (req.method === 'GET' && runMatch) {
      state.runPolls += 1;
      const seq = state.runMode === 'hang' ? ['running'] : ['queued', 'running', 'succeeded'];
      const status = seq[Math.min(state.runPolls - 1, seq.length - 1)];
      const stepStatus = status === 'succeeded' ? 'succeeded' : 'running';
      const step = {
        id: 1, idx: 0, name: 'stage-a', command: 'true', status: stepStatus,
        attempt_count: 1, exit_code: status === 'succeeded' ? 0 : null, output: null,
        error: null, created_at: '2026-01-01T00:00:00Z', started_at: '2026-01-01T00:00:00Z',
        finished_at: null, timeout_ms: 1000, docker: false, env: [], outputs: [],
        max_attempts: 1, backoff_ms: 0, attempts: [],
      };
      if (state.runProgress) {
        const progress = status === 'succeeded'
          ? {
            total: 8, completed: 8, percent: 100, current: null,
            last_completed: 'nginx healthy', failed: null, done: true,
          }
          : state.runPolls >= 2
            ? {
              total: 8, completed: 4, percent: 50,
              current: { name: 'vpn healthy', waiting: true, timeout_secs: 600 },
              last_completed: 'vpn up', failed: null, done: false,
            }
            : {
              total: 8, completed: 0, percent: 0,
              current: { name: 'pre-up artifacts', waiting: false },
              last_completed: null, failed: null, done: false,
            };
        step.progress = progress;
        state.runProgressSnapshots.push(progress);
      }
      return send(200, {
        run: {
          id: Number(runMatch[1]), pipeline_slug: 'fake-pipe', trigger: 'manual',
          trigger_key: 'manual:fake', status, input: null, error: null,
          created_at: '2026-01-01T00:00:00Z', started_at: '2026-01-01T00:00:00Z',
          finished_at: status === 'succeeded' ? '2026-01-01T00:01:00Z' : null,
        },
        steps: [step],
      });
    }

    const spansMatch = url.pathname.match(/^\/trace\/([^/]+)\/spans$/);
    if (req.method === 'GET' && spansMatch) {
      if (req.headers['x-mesh-token'] !== state.spansToken) return send(401, { error: 'unauthorized' });
      const traceId = spansMatch[1];
      if (!/^[0-9a-f]{32}$/.test(traceId)) return send(400, { error: 'invalid_trace_id' });
      return send(200, {
        trace_id: traceId, label: 'Spans da request', otel_enabled: true, truncated: false,
        spans: [{
          span_id: 'b'.repeat(16), parent_span_id: null, name: 'fake-span', start_ns: 1,
          duration_ns: 2, status: 'ok', attributes: {}, service: 'fake',
          created_at: '2026-01-01T00:00:00Z',
        }],
      });
    }

    return send(404, { error: 'not_found' });
  });

  await new Promise((resolve) => server.listen(0, '127.0.0.1', resolve));
  const { port } = server.address();
  return {
    baseUrl: `http://127.0.0.1:${port}`,
    state,
    requestsTo: (pathPrefix) => state.requests.filter((r) => r.url.startsWith(pathPrefix)),
    close: () => new Promise((resolve) => server.close(resolve)),
  };
}
