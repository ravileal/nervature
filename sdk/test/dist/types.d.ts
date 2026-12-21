export interface ConnectOptions {
    /** Base do hub/node, ex. "http://127.0.0.1:8097". */
    baseUrl: string;
    /** Arquivo do token da mesh (trim aplicado). Padrao: env NERV_TOKEN_FILE ou ~/.config/event-hub/mesh-token. */
    tokenFile?: string;
    /** Timeout por requisicao no connect (default 5000). */
    timeoutMs?: number;
    /** fetch injetavel para testes; default e o fetch global do Node >=18. */
    fetch?: typeof fetch;
}
export interface NodeInfo {
    baseUrl: string;
    version: string;
    schemaSupported: number;
}
export type ResourceKind = 'event' | 'delivery' | 'pipeline-run' | 'trace';
/** Identidade/link de um recurso observado, para inspecao fora do SDK. */
export interface ResourceRef {
    kind: ResourceKind;
    id: string;
    topic?: string;
    subscriber?: string;
    url: string;
}
export interface WaitOptions {
    /** Deadline nomeado do polling (default por metodo). */
    timeoutMs?: number;
    /** Intervalo entre amostras; piso de 100ms aplicado pelo SDK. */
    pollMs?: number;
}
export interface WaitForDeliveryOptions extends WaitOptions {
    subscriber?: string;
}
export interface PublishOptions {
    headers?: Record<string, string>;
}
/** Resposta de POST /events/{topic} (202 novo, 200 duplicado idempotente). */
export interface PublishedEvent {
    id: number;
    topic: string;
    deliveriesCreated: number;
    duplicado: boolean;
}
/** Espelho de DeliveryResumo (GET /deliveries). */
export interface DeliveryResumo {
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
    output: unknown;
}
/** Espelho de FlowDelivery (GET /flow). */
export interface FlowDelivery {
    id: number;
    subscriber: string;
    kind: string;
    status: string;
    attempts: number;
    ms: number | null;
    exit_code: number | null;
}
/** Espelho de FlowEvent (GET /flow): o payload NAO e' exposto por esta rota. */
export interface FlowEvent {
    id: number;
    topic: string;
    received_em: string;
    source: {
        kind: string;
        name: string | null;
    };
    cause: {
        event_id: number;
        subscriber: string | null;
    } | null;
    deliveries: FlowDelivery[];
}
export type EventPredicate = (event: FlowEvent) => boolean;
/** Espelho do run renderizado por GET /pipeline-runs/{id}. */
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
/** Telemetria estruturada por container de um step (TEL-1), quando o act a observou. */
export interface PipelineTelemetryNetwork {
    ip_address: string | null;
    ipv6_address: string | null;
    gateway: string | null;
    ipv6_gateway: string | null;
}
export interface PipelineTelemetryEvent {
    kind: string;
    source: string;
    service: string;
    container: string;
    container_id: string | null;
    before_container_id: string | null;
    before_restart_count: number | null;
    healthy_at: string | null;
    started_at: string | null;
    restart_count: number | null;
    running: boolean | null;
    health_status: string | null;
    observed_at: string;
    networks: Record<string, PipelineTelemetryNetwork>;
}
export interface PipelineAttempt {
    id: number;
    step_id: number;
    attempt: number;
    exit_code: number | null;
    output: unknown;
    error: string | null;
    ms: number | null;
    telemetry?: PipelineTelemetryEvent[] | null;
    created_at: string;
}
/** Progresso do substep ativo (FB-1): `timeout_secs` so quando a espera tem teto conhecido. */
export interface PipelineProgressCurrent {
    name: string;
    waiting: boolean;
    timeout_secs?: number;
}
/** Falha nomeada do substep ativo (FB-1), com causa ja redigida pelo hub. */
export interface PipelineProgressFailure {
    substep: string;
    cause: string;
}
/** Estado estruturado de progresso do step (FB-1), derivado de eventos reais do act. */
export interface PipelineStepProgress {
    total: number;
    completed: number;
    percent: number | null;
    current: PipelineProgressCurrent | null;
    last_completed: string | null;
    failed: PipelineProgressFailure | null;
    done: boolean;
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
    outputs: unknown[];
    max_attempts: number;
    backoff_ms: number;
    telemetry?: PipelineTelemetryEvent[] | null;
    /** FB-1: ausente/null em steps legados sem plano declarado. */
    progress?: PipelineStepProgress | null;
    attempts: PipelineAttempt[];
}
export interface PipelineRunDetail {
    run: PipelineRun;
    steps: PipelineStep[];
}
/** Espelho de um span de GET /trace/{trace_id}/spans. */
export interface TraceSpan {
    span_id: string;
    parent_span_id: string | null;
    name: string;
    start_ns: number;
    duration_ns: number;
    status: string;
    attributes: Record<string, unknown> | null;
    service: string | null;
    created_at: string;
}
export interface TraceSpansResponse {
    trace_id: string;
    label: string;
    otel_enabled: boolean;
    spans: TraceSpan[];
    truncated: boolean;
}
export interface TraceGetOptions {
    /** Teto de spans (1..1000, default 1000 como no hub). */
    limit?: number;
}
export interface EventsClient {
    publish(topic: string, payload: unknown, opts?: PublishOptions): Promise<PublishedEvent>;
    waitForEvent(topic: string, predicate: EventPredicate, opts?: WaitOptions): Promise<FlowEvent>;
    waitForDelivery(eventId: number, opts?: WaitForDeliveryOptions): Promise<DeliveryResumo>;
}
export interface PipelinesClient {
    /** Resolve com o detalhe no primeiro estado terminal (succeeded|failed|interrupted). */
    waitRun(runId: number, opts?: WaitOptions): Promise<PipelineRunDetail>;
}
export interface TracesClient {
    get(traceId: string, opts?: TraceGetOptions): Promise<TraceSpansResponse>;
}
export interface ScopeOptions {
    node: string;
    name: string;
}
export interface ScopeTeardownReport {
    node: string;
    name: string;
    /** Somente eventos publicados via o escopo (ids, em ordem de criacao). */
    createdEventIds: number[];
    alreadyTornDown: boolean;
}
export interface Scope {
    readonly node: string;
    readonly name: string;
    readonly closed: boolean;
    events: EventsClient;
    /** Idempotente; fecha o escopo e devolve o relatorio do que ele criou. */
    teardown(): Promise<ScopeTeardownReport>;
}
export interface NervClient {
    readonly baseUrl: string;
    readonly nodeInfo: NodeInfo;
    events: EventsClient;
    pipelines: PipelinesClient;
    traces: TracesClient;
    scope(opts: ScopeOptions): Promise<Scope>;
}
