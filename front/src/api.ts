// The three reads the page performs, and the shapes the hub actually serialises.
//
// Every field name here was copied from the Rust side (`src/dashboard.rs`,
// `src/db/flow.rs`, `src/trace.rs`); nothing is guessed. All three calls are
// same-origin and `cache: "no-store"`, exactly like the vanilla page: the
// binary serves them from the same origin as the HTML, and there is no SSE or
// WebSocket in this front.

/** `hub` block of `GET /status`. */
export interface HubInfo {
  ok: boolean;
  version: string | null;
  started_at?: string;
  uptime_s: number;
  checked_at: string;
}

/** Result of the reachability probe the hub runs on a webhook destination. */
export interface Probe {
  online: boolean;
  ms: number | null;
  detail: string | null;
}

/** Last delivery attempt of a subscriber. */
export interface LastDelivery {
  status: string;
  updated_at: string;
  error: string | null;
}

/** A destination of a topic (`command` or `webhook`). */
export interface Subscriber {
  id: number;
  name: string;
  kind: string;
  target: string | null;
  active: boolean;
  probe: Probe | null;
  last: LastDelivery | null;
}

export interface Topic {
  id: number;
  name: string;
  description: string | null;
  events: number;
  last_event_at: string | null;
  subscribers: Subscriber[];
}

/** `deliveries` is a map status -> count, built from `deliveries_por_status`. */
export type DeliveryCounts = Record<string, number | undefined>;

export interface Stats {
  events_total: number;
  attempts_total?: number;
  proxied_total?: number;
  deliveries: DeliveryCounts;
  last_event_at: string | null;
}

export interface ActivityLastRun {
  status: string;
  started_at: string;
  detail: string | null;
}

/** One scheduled activity (`/status.activities`). */
export interface Activity {
  slug: string;
  name: string;
  status: string;
  next_run_at: string | null;
  last_run_at: string | null;
  runs_count: number;
  max_runs: number | null;
  last_run: ActivityLastRun | null;
}

/** A key the proxy actually extracted — the entry point of a trace. */
export interface Anchor {
  kind: string;
  value: string;
  requests: number;
  last_seen?: string;
}

export interface Status {
  hub: HubInfo;
  stats: Stats;
  topics: Topic[];
  activities: Activity[];
  anchors: Anchor[];
}

export interface FlowSource {
  kind: string;
  name: string | null;
}

export interface FlowCause {
  event_id: number;
  subscriber: string | null;
}

export interface FlowDelivery {
  id: number;
  subscriber: string;
  kind: string;
  status: string;
  attempts: number;
  ms: number | null;
  exit_code: number | null;
}

export interface FlowEvent {
  id: number;
  topic: string;
  received_em: string;
  source: FlowSource;
  cause: FlowCause | null;
  deliveries: FlowDelivery[];
}

/** `GET /flow?per_topic=&topic=` — windowed per topic, one entry per event. */
export interface Flow {
  per_topic: number;
  events_total: number;
  events: FlowEvent[];
}

export interface TraceRow {
  quando: string;
  fonte: string;
  o_que: string;
  quem: string;
  para: string;
  detalhe: string;
  ms: number | null;
  ids?: Array<[string, string]>;
}

export interface RelatedAnchor {
  kind: string;
  valor: string;
}

/** `GET /trace?<kind>=<value>`. */
export interface Trace {
  kind: string;
  valor: string;
  chaves_relacionadas: string[];
  relacionadas: RelatedAnchor[];
  linha_do_tempo: TraceRow[];
  do_proxy: number;
  do_hub: number;
  do_entregas: number;
  correlacionado: boolean;
  avisos: string[];
}

/** `kind=value`, the wire format of an anchor in the URL and in localStorage. */
export function anchorLabel(anchor: { kind: string; value: string }): string {
  return `${anchor.kind}=${anchor.value}`;
}

/** Splits `kind=value` at the FIRST `=`, because a torrent/hash value may contain more. */
export function splitAnchor(key: string): { kind: string; value: string } {
  const sep = key.indexOf('=');
  if (sep < 0) return { kind: key, value: '' };
  return { kind: key.slice(0, sep), value: key.slice(sep + 1) };
}

async function getJson<T>(url: string): Promise<T> {
  const response = await fetch(url, { cache: 'no-store' });
  if (!response.ok) throw new Error(`HTTP ${response.status}`);
  return (await response.json()) as T;
}

export function fetchStatus(): Promise<Status> {
  return getJson<Status>('status');
}

/** Mirrors the vanilla page: the topic is encoded, an empty topic means "all". */
export function flowUrl(perTopic: number, topic: string): string {
  return `flow?per_topic=${perTopic}${topic ? `&topic=${encodeURIComponent(topic)}` : ''}`;
}

export function fetchFlow(perTopic: number, topic: string): Promise<Flow> {
  return getJson<Flow>(flowUrl(perTopic, topic));
}

export function traceUrl(key: string): string {
  const { kind, value } = splitAnchor(key);
  return `trace?${encodeURIComponent(kind)}=${encodeURIComponent(value)}`;
}

export function fetchTrace(key: string): Promise<Trace> {
  return getJson<Trace>(traceUrl(key));
}

/** `e.message` for anything thrown, without leaking `undefined`. */
export function errorMessage(error: unknown): string {
  if (error instanceof Error) return error.message;
  return String(error);
}
