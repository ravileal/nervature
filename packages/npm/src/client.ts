import { HEADERS } from './headers.js';
import type {
  AcceptedEvent,
  Delivery,
  DeliveryFilter,
  Health,
  IngestOptions,
  IngestResult,
  Metrics,
  PublishOptions,
  PublishResult,
  Subscriber,
  SubscriberSpec,
  Topic,
  TopicWithSubscribers,
} from './types.js';

/** Thrown for any non-2xx response from the hub. */
export class EventHubError extends Error {
  readonly status: number;
  readonly body: unknown;

  constructor(status: number, body: unknown, message?: string) {
    super(message ?? `event-hub request failed with HTTP ${status}`);
    this.name = 'EventHubError';
    this.status = status;
    this.body = body;
  }
}

/** Options for {@link EventHubClient}. `fetch` can be injected for testing. */
export interface EventHubClientOptions {
  /** Base URL of the hub, e.g. `http://localhost:18295`. Trailing slashes trimmed. */
  baseUrl?: string;
  /** Custom fetch implementation; defaults to the global `fetch` (Node >= 18). */
  fetch?: typeof fetch;
  /** Headers merged into every request. */
  defaultHeaders?: Record<string, string>;
}

const DEFAULT_BASE_URL = 'http://localhost:18295';

/** Request body accepted by `publishEvent`: a JSON-able value or a raw string. */
export type EventPayload = unknown;

/**
 * Typed, dependency-free client for the event-hub HTTP API.
 *
 * ```ts
 * const hub = new EventHubClient({ baseUrl: 'http://localhost:18295' });
 * const { status, data } = await hub.publishEvent('orders', { id: 1 }, { idempotencyKey: 'k1' });
 * ```
 */
export class EventHubClient {
  readonly baseUrl: string;
  private readonly fetchImpl: typeof fetch;
  private readonly defaultHeaders: Record<string, string>;

  constructor(options: EventHubClientOptions = {}) {
    this.baseUrl = (options.baseUrl ?? DEFAULT_BASE_URL).replace(/\/+$/, '');
    const f = options.fetch ?? globalThis.fetch;
    if (typeof f !== 'function') {
      throw new Error('EventHubClient: global fetch is unavailable; pass options.fetch (Node >= 18 required)');
    }
    this.fetchImpl = f;
    this.defaultHeaders = options.defaultHeaders ?? {};
  }

  // ---------------------------------------------------------------- internal

  private async request<T>(
    method: string,
    path: string,
    body?: string,
    headers: Record<string, string> = {},
  ): Promise<{ status: number; data: T }> {
    const init: RequestInit = {
      method,
      headers: { ...this.defaultHeaders, ...headers },
    };
    if (body !== undefined) init.body = body;

    const res = await this.fetchImpl(this.baseUrl + path, init);

    const text = await res.text();
    let parsed: unknown = null;
    if (text.length > 0) {
      try {
        parsed = JSON.parse(text);
      } catch {
        parsed = text;
      }
    }

    if (!res.ok) {
      throw new EventHubError(res.status, parsed, errorMessage(res.status, parsed));
    }
    return { status: res.status, data: parsed as T };
  }

  // ------------------------------------------------------------- public API

  /** `GET /health` */
  async health(): Promise<Health> {
    return (await this.request<Health>('GET', '/health')).data;
  }

  /** `GET /metrics` */
  async metrics(): Promise<Metrics> {
    return (await this.request<Metrics>('GET', '/metrics')).data;
  }

  /** `POST /topics` -> 201 Topic. */
  async createTopic(name: string, description?: string | null): Promise<Topic> {
    const body = JSON.stringify({ name, description: description ?? null });
    return (await this.request<Topic>('POST', '/topics', body, { 'Content-Type': 'application/json' })).data;
  }

  /** `GET /topics` -> Topic[] with subscribers nested. */
  async listTopics(): Promise<TopicWithSubscribers[]> {
    return (await this.request<TopicWithSubscribers[]>('GET', '/topics')).data;
  }

  /** `POST /topics/{topic}/subscribers` -> 201 Subscriber. */
  async createSubscriber(topic: string, spec: SubscriberSpec): Promise<Subscriber> {
    const body = JSON.stringify({ kind: 'webhook', ...spec });
    return (
      await this.request<Subscriber>(
        'POST',
        `/topics/${encodeURIComponent(topic)}/subscribers`,
        body,
        { 'Content-Type': 'application/json' },
      )
    ).data;
  }

  /**
   * `POST /events/{topic}` -> 202 (fresh) or 200 (duplicate).
   *
   * A string payload is sent verbatim (so a pre-computed signature keeps
   * matching); anything else is `JSON.stringify`-ed. When `signature` is
   * provided it must sign the exact bytes that end up on the wire.
   */
  async publishEvent(topic: string, payload: EventPayload, options: PublishOptions = {}): Promise<PublishResult> {
    const body = typeof payload === 'string' ? payload : JSON.stringify(payload);
    const headers: Record<string, string> = { 'Content-Type': 'application/json' };
    if (options.idempotencyKey !== undefined) headers[HEADERS.idempotency] = options.idempotencyKey;
    if (options.signature !== undefined) headers[HEADERS.signature] = options.signature;
    Object.assign(headers, options.headers ?? {});

    const { status, data } = await this.request<AcceptedEvent>(
      'POST',
      `/events/${encodeURIComponent(topic)}`,
      body,
      headers,
    );
    return { status, data };
  }

  /**
   * `POST /ingest?origem=<name>` -> 202.
   *
   * Requires the hub to be running with `--routes`/`--config`; otherwise the
   * hub answers 404 `{"error":"routing disabled..."}`.
   */
  async ingest(rawPayload: string, options: IngestOptions = {}): Promise<IngestResult> {
    const qs = options.origem !== undefined ? `?origem=${encodeURIComponent(options.origem)}` : '';
    return (
      await this.request<IngestResult>('POST', `/ingest${qs}`, rawPayload, {
        'Content-Type': 'application/json',
      })
    ).data;
  }

  /** `GET /deliveries?status=&topic=&limite=` -> Delivery[]. */
  async listDeliveries(filter: DeliveryFilter = {}): Promise<Delivery[]> {
    const params = new URLSearchParams();
    if (filter.status !== undefined) params.set('status', filter.status);
    if (filter.topic !== undefined) params.set('topic', filter.topic);
    if (filter.limite !== undefined) params.set('limite', String(filter.limite));
    const qs = params.toString();
    return (await this.request<Delivery[]>('GET', `/deliveries${qs ? `?${qs}` : ''}`)).data;
  }

  /** `POST /deliveries/{id}/retry` -> reschedules one delivery. */
  async retryDelivery(id: number): Promise<unknown> {
    return (await this.request<unknown>('POST', `/deliveries/${id}/retry`)).data;
  }

  /** `POST /deliveries/retry-falhas` -> bulk retry of failed deliveries. */
  async retryFailedDeliveries(): Promise<unknown> {
    return (await this.request<unknown>('POST', '/deliveries/retry-falhas')).data;
  }
}

function errorMessage(status: number, body: unknown): string {
  if (body && typeof body === 'object' && 'error' in body && typeof (body as { error: unknown }).error === 'string') {
    return `event-hub HTTP ${status}: ${(body as { error: string }).error}`;
  }
  return `event-hub request failed with HTTP ${status}`;
}
