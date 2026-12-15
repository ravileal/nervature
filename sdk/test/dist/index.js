// SDK de testes do nerv (piloto v0) — primitivas genericas sobre a API HTTP
// do hub: connect validando saude/schema, eventos/entregas com deadline
// nomeado, runs de pipeline e traces tipados, escopo com teardown do que o
// SDK criou. Zero dependencia de runtime (fetch nativo do Node) e zero
// dominio: nenhum termo de anime/download/flavor aqui dentro.
import { existsSync, readFileSync } from 'node:fs';
import { homedir } from 'node:os';
import path from 'node:path';
import { NervConnectError, NervDeliveryFailedError, NervError, NervHttpError, NervInvalidArgumentError, NervProtocolError, NervTimeoutError, ScopeClosedError, } from './errors.js';
export * from './errors.js';
/** Schema de mesh que este SDK fala (espelha MESH_SCHEMA_VERSION do hub). */
export const PROTOCOL_SCHEMA_VERSION = 1;
export const SDK_VERSION = '0.1.0';
const DEFAULT_CONNECT_TIMEOUT_MS = 5000;
const POLL_FLOOR_MS = 100;
const TERMINAL_RUN_STATUSES = new Set(['succeeded', 'failed', 'interrupted']);
function resolveToken(explicitFile) {
    const named = explicitFile ?? process.env.NERV_TOKEN_FILE;
    if (named) {
        let raw;
        try {
            raw = readFileSync(named, 'utf8');
        }
        catch {
            throw new NervConnectError(`token file nao legivel: ${named}`);
        }
        const token = raw.trim();
        if (!token)
            throw new NervConnectError(`token file vazio: ${named}`);
        return token;
    }
    const fallback = path.join(homedir(), '.config', 'event-hub', 'mesh-token');
    if (!existsSync(fallback))
        return undefined;
    try {
        const token = readFileSync(fallback, 'utf8').trim();
        return token || undefined;
    }
    catch {
        return undefined;
    }
}
function sleep(ms) {
    return new Promise((resolve) => setTimeout(resolve, ms));
}
function pollDelay(opts, fallbackMs) {
    return Math.max(POLL_FLOOR_MS, opts?.pollMs ?? fallbackMs);
}
function isRecord(v) {
    return typeof v === 'object' && v !== null && !Array.isArray(v);
}
export async function connect(opts) {
    if (!opts || typeof opts.baseUrl !== 'string' || !opts.baseUrl.trim()) {
        throw new NervInvalidArgumentError('connect: baseUrl obrigatoria');
    }
    let baseUrl = opts.baseUrl.trim();
    try {
        const u = new URL(baseUrl);
        if (u.protocol !== 'http:' && u.protocol !== 'https:') {
            throw new NervInvalidArgumentError(`connect: baseUrl deve ser http(s): ${baseUrl}`);
        }
        baseUrl = baseUrl.replace(/\/+$/, '');
    }
    catch (e) {
        if (e instanceof NervInvalidArgumentError)
            throw e;
        throw new NervInvalidArgumentError(`connect: baseUrl invalida: ${opts.baseUrl}`);
    }
    const token = resolveToken(opts.tokenFile);
    const doFetch = opts.fetch ?? fetch;
    const connectTimeoutMs = opts.timeoutMs ?? DEFAULT_CONNECT_TIMEOUT_MS;
    async function requestJson(method, apiPath, init) {
        const headers = { accept: 'application/json', ...(init?.headers ?? {}) };
        if (token)
            headers['x-mesh-token'] = token;
        const reqInit = { method, headers };
        if (init?.body !== undefined) {
            headers['content-type'] = 'application/json';
            reqInit.body = typeof init.body === 'string' ? init.body : JSON.stringify(init.body);
        }
        const controller = new AbortController();
        const timer = setTimeout(() => controller.abort(), init?.timeoutMs ?? connectTimeoutMs);
        try {
            const res = await doFetch(`${baseUrl}${apiPath}`, { ...reqInit, signal: controller.signal });
            const text = await res.text();
            let json = null;
            try {
                json = text ? JSON.parse(text) : null;
            }
            catch {
                json = null;
            }
            return { status: res.status, json, text };
        }
        catch (e) {
            const detail = e instanceof Error ? e.message : String(e);
            throw new NervConnectError(`${method} ${apiPath} falhou (rede/timeout): ${detail}`);
        }
        finally {
            clearTimeout(timer);
        }
    }
    // --- connect: saude + schema do protocolo ---
    const health = await requestJson('GET', '/health');
    if (health.status !== 200) {
        throw new NervProtocolError(`GET /health -> HTTP ${health.status} (esperado 200 {ok:true,version})`);
    }
    if (!isRecord(health.json) || health.json['ok'] !== true || typeof health.json['version'] !== 'string') {
        throw new NervProtocolError('GET /health sem {ok:true, version:string}: node nao serve o protocolo esperado');
    }
    const version = health.json['version'];
    const mesh = await requestJson('GET', '/mesh/status');
    if (mesh.status === 404) {
        throw new NervProtocolError('GET /mesh/status -> 404: node nao serve o protocolo de mesh esperado');
    }
    if (mesh.status !== 200) {
        throw new NervHttpError(mesh.status, mesh.text, 'GET /mesh/status');
    }
    const schemaObserved = isRecord(mesh.json) ? mesh.json['schema_supported'] : undefined;
    if (schemaObserved !== PROTOCOL_SCHEMA_VERSION) {
        throw new NervProtocolError(`schema_supported=${String(schemaObserved)} (esperado ${PROTOCOL_SCHEMA_VERSION}): suite antiga contra hub incompativel`);
    }
    const nodeInfo = { baseUrl, version, schemaSupported: PROTOCOL_SCHEMA_VERSION };
    const events = {
        async publish(topic, payload, publishOpts) {
            if (typeof topic !== 'string' || !topic.trim()) {
                throw new NervInvalidArgumentError('events.publish: topic obrigatorio');
            }
            const res = await requestJson('POST', `/events/${encodeURIComponent(topic)}`, {
                body: payload ?? {},
                headers: publishOpts?.headers,
            });
            if (res.status !== 200 && res.status !== 202) {
                throw new NervHttpError(res.status, res.text, `POST /events/${topic}`);
            }
            const body = isRecord(res.json) ? res.json : {};
            return {
                id: Number(body['id']),
                topic,
                deliveriesCreated: Number(body['deliveries_created'] ?? 0),
                duplicado: body['duplicado'] === true,
            };
        },
        async waitForEvent(topic, predicate, waitOpts) {
            if (typeof topic !== 'string' || !topic.trim()) {
                throw new NervInvalidArgumentError('events.waitForEvent: topic obrigatorio');
            }
            if (typeof predicate !== 'function') {
                throw new NervInvalidArgumentError('events.waitForEvent: predicate obrigatorio');
            }
            const timeoutMs = waitOpts?.timeoutMs ?? 30_000;
            const delay = pollDelay(waitOpts, 1000);
            const query = `/flow?per_topic=20&topic=${encodeURIComponent(topic)}`;
            const resource = { kind: 'event', id: topic, topic, url: `${baseUrl}${query}` };
            const started = Date.now();
            let lastObserved = null;
            for (;;) {
                try {
                    const res = await requestJson('GET', query);
                    if (res.status === 401)
                        throw new NervHttpError(res.status, res.text, `GET ${query}`);
                    if (res.status === 200 && isRecord(res.json) && Array.isArray(res.json['events'])) {
                        const evs = res.json['events'];
                        lastObserved = evs;
                        for (const ev of evs) {
                            if (predicate(ev))
                                return ev;
                        }
                    }
                    else {
                        lastObserved = { status: res.status };
                    }
                }
                catch (e) {
                    if (e instanceof NervHttpError)
                        throw e;
                    lastObserved = { error: e instanceof Error ? e.message : String(e) };
                }
                const waited = Date.now() - started;
                if (waited >= timeoutMs)
                    throw new NervTimeoutError(resource, lastObserved, timeoutMs, waited);
                await sleep(Math.min(delay, timeoutMs - waited));
            }
        },
        async waitForDelivery(eventId, waitOpts) {
            if (!Number.isInteger(eventId) || eventId <= 0) {
                throw new NervInvalidArgumentError('events.waitForDelivery: eventId deve ser inteiro positivo');
            }
            const timeoutMs = waitOpts?.timeoutMs ?? 30_000;
            const delay = pollDelay(waitOpts, 1000);
            const query = '/deliveries?limite=1000';
            const resource = {
                kind: 'delivery', id: String(eventId), subscriber: waitOpts?.subscriber,
                url: `${baseUrl}${query}`,
            };
            const started = Date.now();
            let lastObserved = null;
            for (;;) {
                try {
                    const res = await requestJson('GET', query);
                    if (res.status === 401)
                        throw new NervHttpError(res.status, res.text, `GET ${query}`);
                    if (res.status === 200 && Array.isArray(res.json)) {
                        const rows = res.json.filter((r) => r.event_id === eventId
                            && (waitOpts?.subscriber === undefined || r.subscriber === waitOpts.subscriber));
                        lastObserved = rows;
                        const delivered = rows.find((r) => r.status === 'delivered');
                        if (delivered)
                            return delivered;
                        const permanent = rows.find((r) => r.status === 'permanent_failure');
                        if (permanent)
                            throw new NervDeliveryFailedError(resource, permanent);
                    }
                    else {
                        lastObserved = { status: res.status };
                    }
                }
                catch (e) {
                    if (e instanceof NervError)
                        throw e;
                    lastObserved = { error: e instanceof Error ? e.message : String(e) };
                }
                const waited = Date.now() - started;
                if (waited >= timeoutMs)
                    throw new NervTimeoutError(resource, lastObserved, timeoutMs, waited);
                await sleep(Math.min(delay, timeoutMs - waited));
            }
        },
    };
    const client = {
        baseUrl,
        nodeInfo,
        events,
        pipelines: {
            async waitRun(runId, waitOpts) {
                if (!Number.isInteger(runId) || runId <= 0) {
                    throw new NervInvalidArgumentError('pipelines.waitRun: runId deve ser inteiro positivo');
                }
                const timeoutMs = waitOpts?.timeoutMs ?? 120_000;
                const delay = pollDelay(waitOpts, 1000);
                const apiPath = `/pipeline-runs/${runId}`;
                const resource = { kind: 'pipeline-run', id: String(runId), url: `${baseUrl}${apiPath}` };
                const started = Date.now();
                let lastObserved = null;
                for (;;) {
                    try {
                        const res = await requestJson('GET', apiPath);
                        if (res.status === 401)
                            throw new NervHttpError(res.status, res.text, `GET ${apiPath}`);
                        if (res.status === 200 && isRecord(res.json)) {
                            const detail = res.json;
                            lastObserved = detail;
                            if (detail.run && TERMINAL_RUN_STATUSES.has(detail.run.status))
                                return detail;
                        }
                        else {
                            lastObserved = { status: res.status, run: null };
                        }
                    }
                    catch (e) {
                        if (e instanceof NervHttpError)
                            throw e;
                        lastObserved = { error: e instanceof Error ? e.message : String(e) };
                    }
                    const waited = Date.now() - started;
                    if (waited >= timeoutMs)
                        throw new NervTimeoutError(resource, lastObserved, timeoutMs, waited);
                    await sleep(Math.min(delay, timeoutMs - waited));
                }
            },
        },
        traces: {
            async get(traceId, traceOpts) {
                if (typeof traceId !== 'string' || !/^[0-9a-f]{32}$/.test(traceId)) {
                    throw new NervInvalidArgumentError('traces.get: traceId deve ser 32 hex minusculos');
                }
                const limit = Math.min(1000, Math.max(1, traceOpts?.limit ?? 1000));
                const apiPath = `/trace/${traceId}/spans?limit=${limit}`;
                const res = await requestJson('GET', apiPath);
                if (res.status !== 200) {
                    throw new NervHttpError(res.status, res.text, `GET /trace/${traceId}/spans`);
                }
                return res.json;
            },
        },
        async scope(scopeOpts) {
            if (!scopeOpts || typeof scopeOpts.node !== 'string' || !scopeOpts.node.trim()) {
                throw new NervInvalidArgumentError('scope: node obrigatorio');
            }
            if (typeof scopeOpts.name !== 'string' || !scopeOpts.name.trim()) {
                throw new NervInvalidArgumentError('scope: name obrigatorio');
            }
            const createdEventIds = [];
            let closed = false;
            const ensureOpen = () => {
                if (closed) {
                    throw new ScopeClosedError(`escopo ${scopeOpts.node}/${scopeOpts.name} ja encerrado (teardown aplicado)`);
                }
            };
            const scopeEvents = {
                async publish(topic, payload, publishOpts) {
                    ensureOpen();
                    const evt = await events.publish(topic, payload, {
                        headers: {
                            ...(publishOpts?.headers ?? {}),
                            'x-nerv-test-scope': `${scopeOpts.node}/${scopeOpts.name}`,
                        },
                    });
                    createdEventIds.push(evt.id);
                    return evt;
                },
                async waitForEvent(topic, predicate, waitOpts) {
                    ensureOpen();
                    return events.waitForEvent(topic, predicate, waitOpts);
                },
                async waitForDelivery(eventId, waitOpts) {
                    ensureOpen();
                    return events.waitForDelivery(eventId, waitOpts);
                },
            };
            return {
                node: scopeOpts.node,
                name: scopeOpts.name,
                get closed() { return closed; },
                events: scopeEvents,
                async teardown() {
                    const already = closed;
                    closed = true;
                    return {
                        node: scopeOpts.node,
                        name: scopeOpts.name,
                        createdEventIds: [...createdEventIds],
                        alreadyTornDown: already,
                    };
                },
            };
        },
    };
    return client;
}
