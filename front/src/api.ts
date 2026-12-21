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

// ---------------------------------------------------------------------------------------------
// Spans por trace_id W3C (`GET /trace/{id}/spans` + `/wide`). Both endpoints are
// behind the mesh token on the hub, so unlike the reads above these send
// `x-mesh-token` (when one is configured) on GETs too; a 401 surfaces as a
// TraceApiError carrying the status, so the view can say so plainly.
// ---------------------------------------------------------------------------------------------

import { normalizeFlame, normalizeSpansDoc } from './traceSpans';
import type { FlameAggNode, TraceSpansDoc } from './traceSpans';

export type { FlameAggNode, TraceSpansDoc };

/** `GET /trace/{trace_id}/wide` (summary fields the view actually shows). */
export interface TraceWide {
  trace_id: string;
  started_at: string;
  duration_ms: number;
  status: string;
  error: string | null;
  span_count: number;
  phases_ms: Record<string, unknown>;
  attributes: Record<string, unknown>;
}

export class TraceApiError extends Error {
  readonly status: number;

  constructor(status: number, message: string) {
    super(message);
    this.name = 'TraceApiError';
    this.status = status;
  }
}

async function getTraceJson<T>(url: string): Promise<T> {
  const headers: Record<string, string> = {};
  const token = meshToken();
  if (token) headers['x-mesh-token'] = token;
  const response = await fetch(url, { cache: 'no-store', headers });
  if (!response.ok) throw new TraceApiError(response.status, `HTTP ${response.status}`);
  return (await response.json()) as T;
}

export function fetchTraceSpans(traceId: string): Promise<TraceSpansDoc> {
  return getTraceJson<unknown>(`trace/${encodeURIComponent(traceId)}/spans`).then(normalizeSpansDoc);
}

export function fetchTraceWide(traceId: string): Promise<TraceWide> {
  return getTraceJson<TraceWide>(`trace/${encodeURIComponent(traceId)}/wide`);
}

/** Aggregated flame tree over a window (`GET /trace/flame?window=1h`). */
export function fetchFlameAgg(windowLabel: string): Promise<FlameAggNode> {
  return getTraceJson<unknown>(`trace/flame?window=${encodeURIComponent(windowLabel)}`).then(
    normalizeFlame,
  );
}

/** `e.message` for anything thrown, without leaking `undefined`. */
export function errorMessage(error: unknown): string {
  if (error instanceof Error) return error.message;
  return String(error);
}

// ---------------------------------------------------------------------------------------------
// Pipelines (M2b). Shapes mirror `src/api_pipelines.rs` / `src/db/pipelines.rs`; `stages` may
// arrive either as an array or as a JSON-encoded string, so it is normalised on the way in.
// ---------------------------------------------------------------------------------------------

export interface PipelineStageOutput {
  kind: string;
  topic: string;
}

export interface PipelineStage {
  name: string;
  command: string;
  timeout_ms: number | null;
  docker: boolean;
  env: string[];
  outputs: PipelineStageOutput[];
  max_attempts: number | null;
  backoff_ms: number | null;
  description?: string | null;
  depends_on?: string[];
}

/** Alias kept for callers that prefer the Rust name. */
export type StageConfig = PipelineStage;

export interface Pipeline {
  slug: string;
  name: string;
  description: string | null;
  stages: PipelineStage[];
  enabled: boolean;
}

export interface PipelineAttempt {
  id: number;
  step_id: number;
  attempt: number;
  exit_code: number | null;
  output: unknown;
  error: string | null;
  ms: number | null;
  created_at: string;
}

export interface PipelineStep {
  id: number;
  idx: number;
  name: string;
  command: string;
  status: string;
  attempt_count: number;
  exit_code: number | null;
  output: unknown;
  error: string | null;
  created_at: string;
  started_at: string | null;
  finished_at: string | null;
  timeout_ms: number | null;
  docker: boolean;
  env: string[];
  outputs: PipelineStageOutput[];
  max_attempts: number;
  backoff_ms: number;
  attempts: PipelineAttempt[];
}

export interface PipelineRun {
  id: number;
  pipeline_slug: string;
  trigger: string;
  trigger_key: string;
  status: string;
  input: unknown;
  error: string | null;
  created_at: string;
  started_at: string | null;
  finished_at: string | null;
}

export interface PipelineRunDetail {
  run: PipelineRun;
  steps: PipelineStep[];
}

function normalizeStageOutput(raw: unknown): PipelineStageOutput {
  const obj = (raw ?? {}) as { kind?: unknown; topic?: unknown };
  return {
    kind: typeof obj.kind === 'string' ? obj.kind : '',
    topic: typeof obj.topic === 'string' ? obj.topic : '',
  };
}

export function normalizeStage(raw: unknown): PipelineStage {
  const obj = (raw ?? {}) as Record<string, unknown>;
  return {
    name: typeof obj.name === 'string' ? obj.name : '',
    command: typeof obj.command === 'string' ? obj.command : '',
    timeout_ms: typeof obj.timeout_ms === 'number' ? obj.timeout_ms : null,
    docker: obj.docker === true,
    env: Array.isArray(obj.env) ? obj.env.filter((v): v is string => typeof v === 'string') : [],
    outputs: Array.isArray(obj.outputs) ? obj.outputs.map(normalizeStageOutput) : [],
    max_attempts: typeof obj.max_attempts === 'number' ? obj.max_attempts : null,
    backoff_ms: typeof obj.backoff_ms === 'number' ? obj.backoff_ms : null,
    description: typeof obj.description === 'string' ? obj.description : null,
    depends_on: Array.isArray(obj.depends_on)
      ? obj.depends_on.filter((v): v is string => typeof v === 'string')
      : undefined,
  };
}

export function normalizeStages(value: unknown): PipelineStage[] {
  let raw: unknown = value;
  if (typeof raw === 'string') {
    try {
      raw = JSON.parse(raw);
    } catch {
      return [];
    }
  }
  if (!Array.isArray(raw)) return [];
  return raw.map(normalizeStage);
}

export function normalizePipeline(raw: unknown): Pipeline {
  const obj = (raw ?? {}) as Record<string, unknown>;
  return {
    slug: typeof obj.slug === 'string' ? obj.slug : '',
    name: typeof obj.name === 'string' ? obj.name : '',
    description: typeof obj.description === 'string' ? obj.description : null,
    stages: normalizeStages(obj.stages),
    enabled: obj.enabled === true || obj.enabled === 1,
  };
}

export function pipelinesUrl(): string {
  return 'pipelines';
}

export function pipelineUrl(slug: string): string {
  return `pipelines/${encodeURIComponent(slug)}`;
}

export function pipelineRunsUrl(slug: string, limite: number): string {
  return `pipelines/${encodeURIComponent(slug)}/runs?limite=${limite}`;
}

export function pipelineRunUrl(id: number | string): string {
  return `pipeline-runs/${encodeURIComponent(String(id))}`;
}

export function fetchPipelines(): Promise<Pipeline[]> {
  return getJson<unknown>(pipelinesUrl()).then((raw) => {
    if (!Array.isArray(raw)) return [];
    return raw.map(normalizePipeline);
  });
}

export function fetchPipelineRuns(slug: string, limite: number): Promise<PipelineRun[]> {
  return getJson<PipelineRun[]>(pipelineRunsUrl(slug, limite));
}

export function fetchPipelineRun(id: number | string): Promise<PipelineRunDetail> {
  return getJson<PipelineRunDetail>(pipelineRunUrl(id));
}

async function postJson<T>(path: string, body: unknown = {}): Promise<T> {
  const res = await fetch(path, { method: 'POST', headers: { 'content-type': 'application/json' }, body: JSON.stringify(body) });
  if (!res.ok) throw new Error(`HTTP ${res.status}`);
  return (await res.json()) as T;
}

export function approvePipelineRun(id: number | string): Promise<unknown> {
  return postJson(`pipeline-runs/${encodeURIComponent(String(id))}/approve`);
}

export function rejectPipelineRun(id: number | string): Promise<unknown> {
  return postJson(`pipeline-runs/${encodeURIComponent(String(id))}/reject`);
}

export interface TriggerPipelineResponse {
  id?: number | string;
  run_id?: number | string;
  run?: { id?: number | string };
}

export function triggerPipeline(slug: string, input?: unknown): Promise<TriggerPipelineResponse> {
  return postJson<TriggerPipelineResponse>(`pipelines/${encodeURIComponent(slug)}/run`, input ?? {});
}

export function triggeredRunId(response: TriggerPipelineResponse | null | undefined): number | string | null {
  if (!response) return null;
  const candidate = response.id ?? response.run_id ?? response.run?.id;
  if (typeof candidate === 'number' || typeof candidate === 'string') return candidate;
  return null;
}

// ---------------------------------------------------------------------------------------------
// Pipeline queue (spec 51/53). Shapes mirror `queue_pipeline_json`, `queue_run_json` and
// `queue_lock_json` in `src/api_pipelines.rs` (backed by `src/pipeline_queue.rs`); the events
// page mirrors `PipelineEvent` in `src/pipeline_events.rs`. Read-only, no token, same-origin.
// ---------------------------------------------------------------------------------------------

/** One declared pipeline with its persisted queue config (`Pipeline.queue`). */
export interface QueuePipelineConfig {
  slug: string;
  /** Declared service label, or null when the pipeline does not declare one. */
  service: string | null;
  stack: string | null;
  /** Canonical lock resource names this pipeline contends for (`normalize_locks`). */
  locks: string[];
  /** Pipeline slugs that must finish first (`depends_on`). */
  depends_on: string[];
}

/**
 * Non-terminal run summary. `blocked_on` keeps the run-detail convention: parsed JSON
 * (`{resources:[...]}` / `{dependencies:[...]}`), a raw string fallback, or null.
 */
export interface QueueRun {
  id: number;
  pipeline: string;
  status: string;
  commit: string | null;
  environment: string | null;
  waiting_reason: string | null;
  blocked_on: unknown;
}

/** One currently held lock. */
export interface QueueLock {
  resource: string;
  run_id: number;
  pipeline: string;
  expires_at: string;
  renewed_at: string;
}

/** `GET /pipeline-queue` → `{pipelines, runs, locks}`. */
export interface PipelineQueue {
  pipelines: QueuePipelineConfig[];
  runs: QueueRun[];
  locks: QueueLock[];
}

/** One durable pipeline event (`PipelineEvent`; `blocked_on` is skipped when absent). */
export interface PipelineEventRow {
  id: number;
  /** Event type, e.g. `pipeline.trigger` / `pipeline.started` / `pipeline.blocked`. */
  type: string;
  timestamp: string;
  run_id: number | null;
  pipeline: string | null;
  service: string | null;
  stack: string | null;
  environment: string | null;
  commit: string | null;
  stage: string | null;
  status: string | null;
  error: string | null;
  code: string | null;
  blocked_on?: unknown;
  payload: unknown;
}

/** `GET /pipeline-events` → `{events, next_since, has_more}`. */
export interface PipelineEventsPage {
  events: PipelineEventRow[];
  next_since: number;
  has_more: boolean;
}

export interface PipelineEventsQuery {
  limit?: number;
  since?: number;
  pipeline?: string;
  status?: string;
}

export function pipelineQueueUrl(): string {
  return 'pipeline-queue';
}

export function fetchPipelineQueue(): Promise<PipelineQueue> {
  return getJson<PipelineQueue>(pipelineQueueUrl());
}

export function pipelineEventsUrl(query: PipelineEventsQuery = {}): string {
  // Built by hand (not URLSearchParams) so a space in a filter encodes as `%20`,
  // the form the rest of the page uses for query values.
  const parts: string[] = [];
  if (query.limit != null) parts.push(`limit=${query.limit}`);
  if (query.since != null) parts.push(`since=${query.since}`);
  if (query.pipeline) parts.push(`pipeline=${encodeURIComponent(query.pipeline)}`);
  if (query.status) parts.push(`status=${encodeURIComponent(query.status)}`);
  return parts.length ? `pipeline-events?${parts.join('&')}` : 'pipeline-events';
}

export function fetchPipelineEvents(query: PipelineEventsQuery = {}): Promise<PipelineEventsPage> {
  return getJson<PipelineEventsPage>(pipelineEventsUrl(query));
}

// ---------------------------------------------------------------------------------------------
// Mesh. Shapes mirror `src/api_mesh.rs` (+ `src/db/mesh.rs` rows and `src/mesh_sync.rs`
// summaries) field by field; nothing is guessed. Mutating calls (`POST`/`PATCH`/`PUT`)
// send `X-Mesh-Token` from localStorage `hub.meshToken` when set, like the vanilla panel.
// ---------------------------------------------------------------------------------------------

export const MESH_TOKEN_KEY = 'hub.meshToken';

export function meshToken(): string {
  try {
    return (localStorage.getItem(MESH_TOKEN_KEY) ?? '').trim();
  } catch {
    return '';
  }
}

/** HTTP failure from a mesh call: `message` is the server `{error}` when it sent one. */
export class MeshApiError extends Error {
  readonly status: number;

  constructor(status: number, message: string) {
    super(message);
    this.name = 'MeshApiError';
    this.status = status;
  }
}

/** `IdentityPublic` (`GET /mesh/identity`, also `node` inside `/mesh/status`). */
export interface MeshIdentity {
  node_id: string;
  name: string;
  namespace: string;
  public_key: string;
  app_version: string;
  schema_version: number;
  mesh_schema_version: number;
  /** `--mesh-host-group`; `null` when group mode is off. */
  host_group?: string | null;
  /** `--mesh-group-priority` (lower wins election); 100 when unset. */
  group_priority?: number;
}

/** `ActivityDigest` inside a group member's responsibilities. */
export interface MeshGroupActivityDigest {
  slug: string;
  next_run_at: string | null;
}

/** `Responsibilities` digest published in group heartbeats. */
export interface MeshGroupResponsibilities {
  topics: string[];
  activities: MeshGroupActivityDigest[];
  pipelines: string[];
}

/** `MemberInfo` (`members` inside `GET /mesh/group`). */
export interface MeshGroupMember {
  node_id: string;
  name: string;
  namespace: string;
  public_url: string;
  priority: number;
  role: string;
  state: string;
  epoch: number;
  responsibilities: MeshGroupResponsibilities;
  last_seen_at: string;
}

/** Leader subset of `GET /mesh/group` (`{node_id, name, public_url}` or `null` while electing). */
export interface MeshGroupLeader {
  node_id: string;
  name: string;
  public_url: string;
}

/** `PendingKey` inside `GET /mesh/group` (`pending`). */
export interface MeshGroupPending {
  namespace: string;
  revision_id: string;
  owner_node_id?: string;
  since?: string | null;
}

/** `GET /mesh/group` discovery + own state; 404 when group mode is off. */
export interface MeshGroupDiscovery {
  group_id: string;
  leader: MeshGroupLeader | null;
  epoch: number;
  preferred_leader_id?: string | null;
  members: MeshGroupMember[];
  self_node_id: string;
  state: string;
  pending: MeshGroupPending[];
  pending_configs?: MeshGroupPending[];
}

/** `PeerView` (`GET|POST /mesh/peers`, `PATCH /mesh/peers/{node_id}`). */
export interface MeshPeer {
  node_id: string;
  name: string;
  namespace: string;
  base_url: string;
  public_key: string;
  app_version: string;
  schema_version: number;
  trust: string;
  last_seen_at: string | null;
  last_error: string | null;
  created_at: string;
  updated_at: string;
}

/** `SubscriptionRow` (`GET /mesh/subscriptions`, `PUT .../{namespace}` answers one row). */
export interface MeshSubscription {
  namespace: string;
  mode: string;
  created_at: string;
  updated_at: string;
}

/** `SyncStateRow` (`sync_states` inside `/mesh/status`). */
export interface MeshSyncState {
  peer_node_id: string;
  namespace: string;
  last_seen_revision_id: string;
  last_sync_at: string | null;
  status: string;
  detail: string | null;
}

/** `HeadView` (`heads` inside `/mesh/status`). */
export interface MeshHead {
  namespace: string;
  revision_id: string;
}

/** `RevisionView` (propose/revisions/head/conflicts); `manifest` is the redacted body. */
export interface MeshRevision {
  revision_id: string;
  namespace: string;
  author_node_id: string;
  prev_hash: string;
  body_hash: string;
  manifest: unknown;
  schema_version: number;
  app_version: string;
  signature: string;
  status: string;
  created_at: string;
}

/** `GET /mesh/status`. */
export interface MeshStatus {
  node: MeshIdentity | null;
  peers: MeshPeer[];
  subscriptions: MeshSubscription[];
  sync_states: MeshSyncState[];
  heads: MeshHead[];
  conflicts: MeshRevision[];
  schema_supported: number;
}

/** `PeerNamespaceResult` inside the `POST /mesh/sync` summary. */
export interface MeshSyncResult {
  peer_node_id: string;
  peer_name: string;
  namespace: string;
  status: string;
  pulled: number;
  pushed: number;
  detail: string | null;
}

/** `SyncSummary` (`POST /mesh/sync`). */
export interface MeshSyncSummary {
  ok: boolean;
  peers_considered: number;
  namespaces_considered: number;
  results: MeshSyncResult[];
}

/** Body of `POST /mesh/namespaces/{ns}/resolve`. */
export interface MeshResolveResult {
  namespace: string;
  revision_id: string;
  action: string;
  applied: boolean;
  revision: MeshRevision;
}

/** `LocalRegistryEntry` (`GET|POST /mesh/registry/local`). */
export interface MeshRegistryEntry {
  node_id: string;
  name: string;
  namespace: string;
  base_url: string;
  pid: number;
  started_at: string;
  port: number;
}

export interface AddMeshPeerInput {
  name: string;
  base_url: string;
  namespace?: string;
  public_key?: string;
}

/** `PatchPeerRequest`: every field optional on the server. */
export interface PatchMeshPeerInput {
  name?: string;
  base_url?: string;
  trust?: string;
}

export type MeshSubscriptionMode = 'observe' | 'apply';
export type MeshResolveAction = 'accept' | 'reject';

export interface AddMeshRegistryEntryInput {
  name: string;
  base_url: string;
  namespace?: string;
}

/** Plain value to serialise as JSON as `body`; mesh calls never send raw/FormData bodies. */
export type MeshFetchInit = Omit<RequestInit, 'body'> & { body?: unknown };

export async function meshFetch<T>(path: string, init?: MeshFetchInit): Promise<T> {
  const method = (init?.method ?? 'GET').toUpperCase();
  const headers: Record<string, string> = { Accept: 'application/json' };
  const token = meshToken();
  if (token && !['GET', 'HEAD', 'OPTIONS'].includes(method)) {
    headers['X-Mesh-Token'] = token;
  }
  const { body, ...rest } = init ?? {};
  const next: RequestInit = { ...rest, headers, cache: init?.cache ?? 'no-store' };
  if (body != null) {
    headers['Content-Type'] = 'application/json';
    next.body = JSON.stringify(body);
  }
  const response = await fetch(path, next);
  let data: unknown = null;
  try {
    data = await response.json();
  } catch {
    data = null;
  }
  if (!response.ok) {
    const serverError =
      data != null && typeof data === 'object' && typeof (data as { error?: unknown }).error === 'string'
        ? (data as { error: string }).error
        : `HTTP ${response.status}`;
    throw new MeshApiError(response.status, serverError);
  }
  return data as T;
}

function meshBody(input: Record<string, string | undefined>): Record<string, string> {
  const body: Record<string, string> = {};
  for (const [key, value] of Object.entries(input)) {
    if (value != null && value.trim() !== '') body[key] = value.trim();
  }
  return body;
}

export function fetchMeshIdentity(): Promise<MeshIdentity> {
  return meshFetch<MeshIdentity>('mesh/identity');
}

export function fetchMeshStatus(): Promise<MeshStatus> {
  return meshFetch<MeshStatus>('mesh/status');
}

/** `GET /mesh/group`; rejects with `MeshApiError` 404 when group mode is off (section stays hidden). */
export function fetchMeshGroup(): Promise<MeshGroupDiscovery> {
  return meshFetch<MeshGroupDiscovery>('mesh/group');
}

export function wakeMeshGroupNode(nodeId: string): Promise<unknown> {
  return meshFetch<unknown>(`mesh/group/wake-node/${encodeURIComponent(nodeId)}`, {
    method: 'POST',
    body: { reason: 'manual', responsibility: 'manual', request_id: `ui-${Date.now()}` },
  });
}

export function sleepMeshGroupNode(nodeId: string): Promise<unknown> {
  return meshFetch<unknown>(`mesh/group/sleep-node/${encodeURIComponent(nodeId)}`, {
    method: 'POST',
  });
}

export function fetchMeshPeers(): Promise<MeshPeer[]> {
  return meshFetch<MeshPeer[]>('mesh/peers');
}

export function addMeshPeer(input: AddMeshPeerInput): Promise<MeshPeer> {
  return meshFetch<MeshPeer>('mesh/peers', {
    method: 'POST',
    body: meshBody({
      name: input.name,
      base_url: input.base_url,
      namespace: input.namespace,
      public_key: input.public_key,
    }),
  });
}

export function patchMeshPeer(nodeId: string, patch: PatchMeshPeerInput): Promise<MeshPeer> {
  return meshFetch<MeshPeer>(`mesh/peers/${encodeURIComponent(nodeId)}`, {
    method: 'PATCH',
    body: patch,
  });
}

export function fetchMeshSubscriptions(): Promise<MeshSubscription[]> {
  return meshFetch<MeshSubscription[]>('mesh/subscriptions');
}

export function setMeshSubscription(namespace: string, mode: MeshSubscriptionMode): Promise<MeshSubscription> {
  return meshFetch<MeshSubscription>(`mesh/subscriptions/${encodeURIComponent(namespace)}`, {
    method: 'PUT',
    body: { mode },
  });
}

export function proposeMeshRevision(namespace: string): Promise<MeshRevision> {
  return meshFetch<MeshRevision>(`mesh/namespaces/${encodeURIComponent(namespace)}/propose`, {
    method: 'POST',
    body: {},
  });
}

export function fetchMeshRevisions(namespace: string): Promise<MeshRevision[]> {
  return meshFetch<MeshRevision[]>(`mesh/namespaces/${encodeURIComponent(namespace)}/revisions`);
}

export function triggerMeshSync(): Promise<MeshSyncSummary> {
  return meshFetch<MeshSyncSummary>('mesh/sync', {
    method: 'POST',
    body: {},
  });
}

export function resolveMeshConflict(
  namespace: string,
  revisionId: string,
  action: MeshResolveAction,
): Promise<MeshResolveResult> {
  return meshFetch<MeshResolveResult>(`mesh/namespaces/${encodeURIComponent(namespace)}/resolve`, {
    method: 'POST',
    body: { revision_id: revisionId, action },
  });
}

export function fetchMeshRegistry(): Promise<MeshRegistryEntry[]> {
  return meshFetch<MeshRegistryEntry[]>('mesh/registry/local');
}

export function addMeshRegistryEntry(input: AddMeshRegistryEntryInput): Promise<MeshRegistryEntry> {
  return meshFetch<MeshRegistryEntry>('mesh/registry/local', {
    method: 'POST',
    body: meshBody({
      name: input.name,
      base_url: input.base_url,
      namespace: input.namespace,
    }),
  });
}


export interface MeshRelease {
  version: string;
  image: string;
  sha256: string;
  notes: string;
  url: string;
  published_by: string;
  published_at: string;
}

export interface MeshRolloutNode {
  node_id: string;
  name: string;
  namespace: string;
  app_version: string;
  schema_version: number;
  role: string;
  state: string;
  drift: 'ok' | 'drift' | 'no_target' | string;
  suggested_step: number;
  public_url: string;
}

export interface MeshRollout {
  desired: MeshRelease;
  group_id: string | null;
  leader_node_id: string | null;
  summary: { total: number; ok: number; drifted: number };
  nodes: MeshRolloutNode[];
  note?: string;
}

export function fetchMeshRelease(): Promise<MeshRelease> {
  return meshFetch<MeshRelease>('mesh/release');
}

export function putMeshRelease(body: { version: string; image?: string; sha256?: string; notes?: string; url?: string }): Promise<MeshRelease> {
  return meshFetch<MeshRelease>('mesh/release', { method: 'PUT', body });
}

export function fetchMeshRollout(): Promise<MeshRollout> {
  return meshFetch<MeshRollout>('mesh/rollout');
}

export function promoteMeshGroupNode(nodeId: string): Promise<unknown> {
  return meshFetch<unknown>(`mesh/group/promote/${encodeURIComponent(nodeId)}`, { method: 'POST', body: {} });
}
