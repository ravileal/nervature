/**
 * Wire types mirroring the event-hub HTTP API (api.rs / models.rs).
 * Field names are snake_case exactly as the hub serializes them.
 */

/** `POST /topics` -> 201 Topic */
export interface Topic {
  id: number;
  name: string;
  description: string | null;
  created_at: string;
}

/** Subscriber as nested inside `GET /topics` (SubscriberSummary in Rust). */
export interface SubscriberSummary {
  id: number;
  name: string;
  url: string | null;
  active: number;
  max_attempts: number;
  backoff_ms: number;
  kind: string;
  command: string | null;
  timeout_ms: number | null;
}

/** `GET /topics` item: a Topic with its subscribers nested. */
export interface TopicWithSubscribers extends Topic {
  subscribers: SubscriberSummary[];
}

/** `POST /topics/{topic}/subscribers` -> 201 (note: no `secret` echoed back). */
export interface Subscriber {
  id: number;
  topic_id: number;
  name: string;
  url: string | null;
  active: number;
  max_attempts: number;
  backoff_ms: number;
  kind: string;
  command: string | null;
  timeout_ms: number | null;
}

/** Body accepted by `POST /topics/{topic}/subscribers`. */
export interface SubscriberSpec {
  name: string;
  /** Required when kind === 'webhook'. */
  url?: string;
  /** HMAC secret used to sign deliveries hub -> consumer (X-Event-Hub-Signature). */
  secret?: string;
  max_attempts?: number;
  backoff_ms?: number;
  /** Defaults to 'webhook' on the hub. */
  kind?: 'webhook' | 'command';
  /** Required when kind === 'command'. */
  command?: string;
  timeout_ms?: number;
}

/** `POST /events/{topic}` response body (AcceptedEvent in Rust). */
export interface AcceptedEvent {
  id: number;
  deliveries_created: number;
  duplicado: boolean;
}

/** Result of publishEvent: the HTTP status plus the parsed body. */
export interface PublishResult {
  /** 202 for a fresh event, 200 when the idempotency key was already used. */
  status: number;
  data: AcceptedEvent;
}

/** `POST /ingest?origem=` response body. */
export interface IngestResult {
  event_ids: number[];
  topics: string[];
}

/** `GET /deliveries` item (DeliveryResumo in Rust). */
export interface Delivery {
  id: number;
  status: string;
  attempts: number;
  next_attempt_at: string | null;
  last_error: string | null;
  event_id: number;
  topic: string;
  subscriber: string;
  url: string | null;
  kind: string;
  exit_code: number | null;
  output: string | null;
}

/** `GET /deliveries` query filters. */
export interface DeliveryFilter {
  status?: string;
  topic?: string;
  /** Clamped by the hub to 1..1000, default 50. */
  limite?: number;
}

/** `GET /health` */
export interface Health {
  ok: boolean;
  version: string;
}

/** `GET /metrics` */
export interface Metrics {
  events_total: number;
  deliveries: Record<string, number>;
  attempts_total: number;
  topics: number;
  subscribers: number;
  proxied_total: number;
  proxied: Record<string, number>;
}

/** Options for `publishEvent`. */
export interface PublishOptions {
  /**
   * Sets `X-Idempotencia` (note: NO trailing "y"). This is the header the hub
   * actually reads; `X-Idempotency` is silently ignored (the README documents
   * the wrong name).
   */
  idempotencyKey?: string;
  /**
   * Sets `X-Signature` (e.g. `sha256=<hex>`). Only enforced when the hub was
   * started with an `--hmac-secret`; harmless otherwise.
   */
  signature?: string;
  /** Extra raw headers, merged last (useful to reproduce the ignored-header gotcha). */
  headers?: Record<string, string>;
}

/** Options for `ingest`. */
export interface IngestOptions {
  origem?: string;
}
