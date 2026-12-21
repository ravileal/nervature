use crate::trace;
use axum::body::Bytes;
use axum::extract::{DefaultBodyLimit, Path, Query, RawQuery, State};
use axum::http::header::{HeaderValue, CACHE_CONTROL, CONTENT_DISPOSITION, CONTENT_TYPE};
use axum::http::{HeaderMap, StatusCode};
use axum::response::sse::{Event, KeepAlive, Sse};
use axum::response::{Html, IntoResponse, Response};
use axum::routing::{get, post};
use axum::{Json, Router};
use chrono::{DateTime, Utc};
use futures_util::StreamExt;
use serde::Deserialize;
use serde::Serialize;
use serde_json::{json, Map, Value};
use sqlx::SqlitePool;
use std::convert::Infallible;
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, RwLock};
use std::time::Duration;
use tokio::sync::{broadcast, watch, Mutex};
use tracing::{error, warn, Instrument};

use crate::cache::SubscriberCache;
use crate::db;
use crate::destinations::command;
use crate::destinations::{DeliveryContext, Executor};
use crate::hub_trace;
use crate::ingest::{self, ErrorIngest};
use crate::logstore::{
    canonicalize_level, is_canonical_level, normalize_ts, LogDraft, LogFilter, LogOrder, LogStore,
    DEFAULT_EXPORT_LIMIT, DEFAULT_LIST_LIMIT, MAX_ATTRS_JSON_BYTES, MAX_ATTR_KEYS, MAX_BATCH,
    MAX_BODY_BYTES, MAX_CONTAINER_BYTES, MAX_EXPORT_LIMIT, MAX_LIST_LIMIT, MAX_MESSAGE_BYTES,
    MAX_MODULE_BYTES, MAX_SERVICE_BYTES, MAX_TRACE_ID_BYTES,
};
use crate::models::{NewSubscriberRequest, NewTipoRequest};
use crate::otel;
use crate::routes::{comando_valido, EventsConfig};
use crate::service::{self, ErrorIngestao};
use crate::spanstore::{
    is_valid_span_id, is_valid_trace_id, SpanRow, SpanStore, WideEvent, MAX_ATTRIBUTES,
    MAX_ATTRIBUTE_VALUE_BYTES,
};

/// T3: span da leg app->hub nos POSTs de trabalho (`/run` e `/activities*`).
///
/// Mesmo contrato do span do `/ingest`: `traceparent` W3C válido vira um
/// `hub.ingest` com `original_dst=172.23.0.2:8095`, método, rota e status reais.
/// GETs (inclusive `/health`) não geram span: a checagem de método está aqui, não
/// na rota. Fail-open: a resposta nunca depende do span.
pub(crate) async fn hub_span_layer(
    State(state): State<AppState>,
    request: axum::extract::Request,
    next: axum::middleware::Next,
) -> Response {
    if request.method() != axum::http::Method::POST {
        return next.run(request).await;
    }
    let traceparent = request
        .headers()
        .get("traceparent")
        .and_then(|value| value.to_str().ok())
        .map(str::to_string);
    let route = request.uri().path().to_string();
    let response = next.run(request).await;
    // Grupo com proxy para o líder: o líder emite o span; evita span duplicado.
    let proxied = state
        .group_gate
        .as_ref()
        .is_some_and(|gate| gate.config().enabled() && !gate.allows_execution());
    if !proxied {
        hub_trace::record(
            SpanStore::new(state.pool.clone()),
            traceparent.as_deref(),
            "POST",
            &route,
            response.status().as_u16(),
        );
    }
    response
}

#[derive(Clone)]
pub struct AppState {
    pub pool: SqlitePool,
    pub cache: Arc<SubscriberCache>,
    pub recarga: watch::Sender<u64>,
    pub hmac_secret: Option<Arc<String>>,
    /// Routes config, swappable at runtime by `POST /config/reload`. Readers clone the
    /// `Arc<EventsConfig>` out of the guard and drop it before awaiting; `None` means the hub
    /// booted without `--config` (same semantics as before the reload feature).
    pub routes: Arc<RwLock<Option<Arc<EventsConfig>>>>,
    /// Path given to `--config`, reloaded by `POST /config/reload`. Empty in tests.
    pub config_path: PathBuf,
    /// Directory given to `--executor-scripts` (host path, captured at boot). `GET /tray/menu`
    /// filters declared items against it only when it exists in this process's filesystem; empty
    /// or absent means "no local view" and the declared items are served as-is.
    pub executor_scripts: PathBuf,
    /// Serializes reloads: one writer applies DB/mDNS/nginx/routes at a time.
    pub reload_lock: Arc<Mutex<()>>,
    /// Fila em memória: o `/ingest` avisa por aqui que entrou trabalho, e o dispatcher acorda na
    /// hora em vez de esperar o próximo tick de polling. Ver `src/fila.rs` para o desenho.
    pub fila: crate::fila::FilaAviso,
    /// Cliente dos probes do dashboard (`GET /status`). Timeout curto, sem redirect: ver
    /// `src/dashboard.rs`.
    pub http: reqwest::Client,
    /// Quando este processo subiu — o dashboard mostra o uptime.
    pub started: DateTime<Utc>,
    /// Canal ao vivo (SSE). Produto separado das deliveries: sem banco, sem retry, sem
    /// histórico. Ver `src/stream.rs`.
    pub stream: crate::stream::StreamHub,
    /// Executor do `POST /run` (execução síncrona). `None` = endpoint indisponível; o binário
    /// sempre preenche, os testes que não exercitam `/run` deixam vazio.
    pub executor: Option<Arc<DeliveryContext>>,
    /// Mesh config (opt-in). No behavior change when disabled.
    pub mesh: crate::mesh::MeshConfig,
    /// Shared coordinator used by the activity scheduler and the manual `/pipelines/.../run` API.
    /// `None` in tests that do not trigger pipelines; the binary always fills it.
    pub pipeline_worker: Option<Arc<crate::pipelines::PipelineWorker>>,

    /// Durable pipeline event log + live fan-out (SSE). Always present.
    pub pipeline_events: Arc<crate::pipeline_events::PipelineEventHub>,
    /// Host-group runtime gate (opt-in via `--mesh-host-group`). `None` when
    /// group mode is off or in tests that do not exercise it; the binary
    /// fills it whenever the group is enabled.
    pub group_gate: Option<Arc<crate::mesh_group::GroupGate>>,
    /// Ephemeral service manager (optional).
    pub ephemeral: Option<Arc<crate::ephemeral::EphemeralManager>>,
    /// Managed mDNS publisher (config block `mdns`). `None` when the legacy
    /// `--mdns-backend`/`--mdns-name` path owns mDNS or when mDNS is off. Swap-able at runtime.
    pub mdns: Arc<RwLock<Option<Arc<crate::mdns::MdnsManager>>>>,
    /// Validated `mdns` block that built `mdns`; supplies `domain` to `/mdns/address`.
    pub mdns_config: Arc<RwLock<crate::routes::MdnsConfig>>,
    /// Legacy `--mdns-backend`/`--mdns-name` publisher captured at boot (resolved kind, name and
    /// the real listener port). The reload withdraws it when the managed `mdns` block turns on
    /// and announces it again when the block turns off. `None` when no legacy publisher ran.
    pub legacy_mdns: Arc<RwLock<Option<crate::mdns::LegacyMdns>>>,
    /// Nginx plugin runtime (versioned config + Docker backend + render seam).
    ///
    /// `None` in tests that do not exercise `/nginx/*`; the binary always fills it.
    pub nginx: Option<Arc<crate::nginx_plugin::NginxRuntime>>,
    /// Logs centralizados: mapa serviço -> token (`NERVATURE_LOG_TOKENS`, carregado no `main`).
    pub logs: crate::logstore::LogsAuth,
}

impl AppState {
    pub(crate) fn sinalizar_recarga(&self) {
        let atual = *self.recarga.borrow();
        let _ = self.recarga.send(atual.wrapping_add(1));
    }
}

pub fn router(state: AppState) -> Router {
    let app = Router::new()
        .route("/", get(dashboard))
        .route("/status", get(status))
        .route("/health", get(health))
        .route("/update", get(update_info))
        .route("/ready", get(ready))
        .route("/metrics", get(metrics))
        .route("/metrics/prometheus", get(metrics_prometheus))
        .route(
            "/executor/config",
            get(get_executor_config).put(put_executor_config),
        )
        .route("/topics", post(create_topic).get(list_topics))
        .route("/topics/{topic}/subscribers", post(create_subscriber))
        .route("/events/{topic}", post(receber_event))
        .route("/ingest", post(ingest))
        .route(
            "/logs",
            get(list_logs)
                .post(post_logs)
                .layer(DefaultBodyLimit::max(MAX_BODY_BYTES)),
        )
        .route("/logs/export", get(export_logs))
        .route("/logs/stream", get(stream_logs))
        // Execução síncrona: um command no container descartável, resposta com stdout/exit code.
        // Não é delivery: nada vai para `deliveries`/`attempts`.
        .route(
            "/run",
            post(run_command).layer(axum::middleware::from_fn_with_state(
                state.clone(),
                hub_span_layer,
            )),
        )
        // Apply a versioned repo-owned config file into a namespace (dry-run supported).
        .route("/config/apply", post(apply_repo_config))
        .route("/config/plan", post(plan_repo_config))
        .route("/config/rollback", post(rollback_repo_config))
        .route("/config/status", get(config_status))
        .route("/config/sync-runs", get(list_config_sync_runs))
        .route(
            "/config/mappings",
            get(list_config_mappings).post(upsert_config_mapping),
        )
        .route(
            "/config/mappings/{id}",
            axum::routing::delete(delete_config_mapping),
        )
        .route("/config/sync/github", post(sync_github_config))
        // Reload of the `--config` file in place. Same fail-closed auth as `/nginx/*`: a hub
        // without a configured token answers 401 (never the permissive `/ingest` guard).
        .merge(
            crate::config_reload::router().route_layer(
                axum::middleware::from_fn_with_state(
                    state.clone(),
                    require_configured_token_layer,
                ),
            ),
        )
        // Tray launcher menu: read-only, same fail-closed guard as `/nginx/*` (a hub without a
        // configured token answers 401 and never renders the menu).
        .merge(
            crate::tray_api::router().route_layer(axum::middleware::from_fn_with_state(
                state.clone(),
                require_configured_token_layer,
            )),
        )
        // Managed mDNS: resolve one name of the config block to its FQDN/A record.
        .route("/mdns/address", get(mdns_address))
        .route("/deliveries", get(list_deliveries))
        .route("/deliveries/{id}/retry", post(retry_delivery))
        .route("/deliveries/retry-falhas", post(post_retry_falhas))
        .route("/proxied", get(list_proxied))
        .route("/trace", get(get_trace))
        // Spans técnicos da request e wide event derivado da mesma tabela `spans`.
        .route("/trace/flame", get(get_trace_flame))
        .route("/trace/{trace_id}/spans", get(get_trace_spans))
        .route("/trace/{trace_id}/wide", get(get_trace_wide))
        // Ruling aceito: o limite de corpo do axum responde 413 antes do handler,
        // portanto antes da checagem de token (401); sem vazamento de token no erro.
        .route(
            "/trace/spans/ingest",
            post(post_trace_spans_ingest).layer(DefaultBodyLimit::max(INGEST_MAX_BODY_BYTES)),
        )
        // Visao de sequencia do dashboard: events recentes com o fan-out de cada um.
        .route("/flow", get(get_flow))
        // Stream ao vivo (SSE): produto separado das deliveries — sem banco, sem retry.
        .route("/stream", get(stream_live))
        .route("/stream/stats", get(stream_stats))
        .route("/stream/{topic}", post(publish_stream))
        // Ephemeral services
        .route("/ephemeral/services", get(list_ephemeral_services))
        .route(
            "/ephemeral/services/{name}/wake",
            post(wake_ephemeral_service),
        )
        .route(
            "/ephemeral/services/{name}/sleep",
            post(sleep_ephemeral_service),
        )
        // Plugin Nginx: status/plan/apply com token fail closed (`src/nginx_plugin.rs`).
        // A auth é um layer das rotas, não um check no handler: sem token a resposta é 401
        // antes de qualquer extractor de body (nunca 415/400 por corpo ausente/inválido).
        .merge(
            crate::nginx_plugin::router().route_layer(axum::middleware::from_fn_with_state(
                state.clone(),
                crate::nginx_plugin::auth_layer,
            )),
        )
        // Atividades agendadas: o router delas tem o mesmo `AppState`, entao o merge acontece
        // antes do `with_state` (que fecha o estado de todos os routers de uma vez).
        .merge(crate::api_activities::router().route_layer(
            axum::middleware::from_fn_with_state(state.clone(), hub_span_layer),
        ))
        .merge(crate::api_pipelines::router())
        .merge(crate::api_pipeline_events::router())
        .merge(crate::api_pipeline_subscriptions::router())
        // Write trigger isolado: auth fail-closed (`x-mesh-token` configurado) so nesta rota.
        // O layer roda antes dos extractors, entao corpo vazio/invalido sem token = 401, nunca
        // 400/415. As rotas de leitura (`GET /pipelines/...`) seguem sem auth.
        .merge(crate::api_pipelines::run_router().route_layer(
            axum::middleware::from_fn_with_state(state.clone(), require_configured_token_layer),
        ))
        .merge(crate::api_pipeline_subscriptions::write_router().route_layer(
            axum::middleware::from_fn_with_state(state.clone(), require_configured_token_layer),
        ))
        .merge(crate::api_agent_chat::router())
        // `/nerv/*`: same fail-closed token layer as the pipeline trigger.
        .merge(
            crate::nerv_api::router().route_layer(axum::middleware::from_fn_with_state(
                state.clone(),
                require_configured_token_layer,
            )),
        );

    let app = if state.mesh.enabled() {
        app.merge(crate::api_mesh::router())
    } else {
        app
    };

    app.with_state(state)
}

#[derive(Debug, Deserialize)]
struct ApplyRepoConfigRequest {
    namespace: String,
    /// The config file content (YAML or JSON).
    config: String,
    #[serde(default)]
    dry_run: bool,
    /// Dangerous: prunes subscribers/activities not present in file. Default false.
    #[serde(default)]
    prune: bool,
}

async fn apply_repo_config(
    State(state): State<AppState>,
    headers: HeaderMap,
    Json(body): Json<ApplyRepoConfigRequest>,
) -> (StatusCode, Json<Value>) {
    if let Some(err) = require_mesh_token(&state, &headers) {
        return err;
    }
    match crate::repo_config::apply_text(
        &state.pool,
        &body.namespace,
        &body.config,
        body.dry_run,
        body.prune,
    )
    .await
    {
        Ok(report) => {
            if let Some(mgr) = state.ephemeral.as_ref() {
                let _ = mgr.load_from_db().await;
                mgr.spawn_gates().await;
                mgr.touch_namespace(&report.namespace).await;
            }
            // Record manual applies (non-dry-run) so they appear in history and can be rolled back.
            if !body.dry_run {
                let summary_json = serde_json::to_string(&report.summary).ok();
                let sha = format!(
                    "manual:{}",
                    chrono::Utc::now().timestamp_nanos_opt().unwrap_or_default()
                );
                let run = crate::db::config_sync::insert_sync_run(
                    &state.pool,
                    &crate::db::config_sync::NewConfigSyncRun {
                        provider: "manual",
                        repo: &format!("manual/{}", body.namespace.trim()),
                        namespace: &report.namespace,
                        ref_name: None,
                        sha: &sha,
                        config_path: None,
                        status: "applied",
                        summary_json: summary_json.as_deref(),
                        error: None,
                        config_body: crate::db::config_sync::storable_config_body(
                            "applied",
                            &body.config,
                        ),
                    },
                )
                .await;
                if let Err(e) = run {
                    return error_internal(&e);
                }
            }
            (
                StatusCode::OK,
                Json(serde_json::to_value(report).unwrap_or_else(|_| json!({"ok":true}))),
            )
        }
        Err(e) => (
            StatusCode::BAD_REQUEST,
            Json(json!({"error": e.to_string()})),
        ),
    }
}

#[derive(Debug, Deserialize)]
struct PlanRepoConfigRequest {
    namespace: String,
    /// The config file content (YAML or JSON).
    config: String,
    /// Accepted for compatibility but ignored: /config/plan always runs as dry-run.
    #[serde(default)]
    dry_run: bool,
    /// Accepted for compatibility but ignored: plan never prunes.
    #[serde(default)]
    prune: bool,
}

async fn plan_repo_config(
    State(state): State<AppState>,
    headers: HeaderMap,
    Json(body): Json<PlanRepoConfigRequest>,
) -> (StatusCode, Json<Value>) {
    if let Some(err) = require_mesh_token(&state, &headers) {
        return err;
    }
    // Accepted for compatibility; plan always forces dry_run=true, prune=false.
    let _ = (body.dry_run, body.prune);
    match crate::repo_config::apply_text(&state.pool, &body.namespace, &body.config, true, false)
        .await
    {
        Ok(report) => (
            StatusCode::OK,
            Json(serde_json::to_value(report).unwrap_or_else(|_| json!({"ok":true}))),
        ),
        Err(e) => (
            StatusCode::BAD_REQUEST,
            Json(json!({"error": e.to_string()})),
        ),
    }
}

#[derive(Debug, Deserialize)]
struct RollbackRepoConfigRequest {
    namespace: String,
}

async fn rollback_repo_config(
    State(state): State<AppState>,
    headers: HeaderMap,
    Json(body): Json<RollbackRepoConfigRequest>,
) -> (StatusCode, Json<Value>) {
    if let Some(err) = require_mesh_token(&state, &headers) {
        return err;
    }
    let namespace = body.namespace.trim();
    if namespace.is_empty() {
        return (
            StatusCode::BAD_REQUEST,
            Json(json!({"error":"namespace is required"})),
        );
    }
    let run = match crate::db::config_sync::latest_applied_with_body(&state.pool, namespace).await {
        Ok(r) => r,
        Err(e) => return error_internal(&e),
    };
    let Some(run) = run else {
        return (
            StatusCode::NOT_FOUND,
            Json(
                json!({"error":"no applied config with stored body found for namespace", "namespace": namespace}),
            ),
        );
    };
    let config_body = run.config_body.clone().unwrap_or_default();
    match crate::repo_config::apply_text(&state.pool, namespace, &config_body, false, false).await {
        Ok(report) => {
            let summary_json = serde_json::to_string(&report.summary).ok();
            let sha = format!(
                "rollback:{}:{}",
                run.id,
                chrono::Utc::now().timestamp_nanos_opt().unwrap_or_default()
            );
            let rollback_run = crate::db::config_sync::insert_sync_run(
                &state.pool,
                &crate::db::config_sync::NewConfigSyncRun {
                    provider: "rollback",
                    repo: &run.repo,
                    namespace,
                    ref_name: run.ref_name.as_deref(),
                    sha: &sha,
                    config_path: run.config_path.as_deref(),
                    status: "applied",
                    summary_json: summary_json.as_deref(),
                    error: None,
                    config_body: crate::db::config_sync::storable_config_body(
                        "applied",
                        &config_body,
                    ),
                },
            )
            .await;
            let rollback_run_id = match rollback_run {
                Ok(r) => Some(r.id),
                Err(e) => return error_internal(&e),
            };
            (
                StatusCode::OK,
                Json(json!({
                    "namespace": namespace,
                    "rolled_back_to_run_id": run.id,
                    "rolled_back_to_sha": run.sha,
                    "rolled_back_to_created_at": run.created_at,
                    "run_id": rollback_run_id,
                    "summary": report.summary,
                    "changed": report.changed
                })),
            )
        }
        Err(e) => (
            StatusCode::BAD_REQUEST,
            Json(json!({"error": e.to_string(), "rolled_back_to_run_id": run.id})),
        ),
    }
}

#[derive(Debug, Deserialize)]
struct ListSyncRunsQuery {
    limit: Option<i64>,
    namespace: Option<String>,
    repo: Option<String>,
}

async fn list_config_sync_runs(
    State(state): State<AppState>,
    headers: HeaderMap,
    Query(query): Query<ListSyncRunsQuery>,
) -> (StatusCode, Json<Value>) {
    if let Some(err) = require_mesh_token(&state, &headers) {
        return err;
    }
    let limit = query.limit.unwrap_or(50).clamp(1, 500);
    let namespace = query
        .namespace
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty());
    let repo = query
        .repo
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty());
    match crate::db::config_sync::list_sync_runs(
        &state.pool,
        crate::db::config_sync::SyncRunFilter {
            namespace,
            repo,
            limit,
        },
    )
    .await
    {
        Ok(runs) => (
            StatusCode::OK,
            Json(json!({ "runs": runs, "limit": limit })),
        ),
        Err(e) => error_internal(&e),
    }
}

async fn config_status(
    State(state): State<AppState>,
    headers: HeaderMap,
) -> (StatusCode, Json<Value>) {
    if let Some(err) = require_mesh_token(&state, &headers) {
        return err;
    }
    let counts = match crate::db::config_sync::count_runs_by_status(&state.pool).await {
        Ok(v) => v,
        Err(e) => return error_internal(&e),
    };
    let last_runs = match crate::db::config_sync::last_runs_by_target(&state.pool).await {
        Ok(v) => v,
        Err(e) => return error_internal(&e),
    };
    (
        StatusCode::OK,
        Json(json!({
            "counts_by_status": counts,
            "last_runs_by_target": last_runs,
        })),
    )
}

#[derive(Debug, Deserialize)]
struct UpsertConfigMappingRequest {
    #[serde(default = "default_github_provider")]
    provider: String,
    repo: String,
    namespace: String,
    #[serde(default = "default_config_path")]
    config_path: String,
    #[serde(default = "default_true")]
    enabled: bool,
}

fn default_github_provider() -> String {
    "github".to_string()
}

fn default_config_path() -> String {
    crate::repo_sync::DEFAULT_CONFIG_PATH.to_string()
}

fn default_true() -> bool {
    true
}

pub(crate) fn require_mesh_token(
    state: &AppState,
    headers: &HeaderMap,
) -> Option<(StatusCode, Json<Value>)> {
    if let Some(expected) = state
        .mesh
        .token
        .as_ref()
        .map(|s| s.trim())
        .filter(|s| !s.is_empty())
    {
        let provided = headers
            .get("x-mesh-token")
            .and_then(|v| v.to_str().ok())
            .unwrap_or("");
        if provided != expected {
            return Some((
                StatusCode::UNAUTHORIZED,
                Json(json!({"error":"unauthorized"})),
            ));
        }
    }
    None
}

/// Igualdade em tempo constante (sem dependência nova): não para no primeiro byte diferente.
/// Único dono do primitivo — o plugin Nginx consome este helper.
pub(crate) fn constant_time_eq(expected: &str, provided: &str) -> bool {
    let expected = expected.as_bytes();
    let provided = provided.as_bytes();
    if expected.len() != provided.len() {
        return false;
    }
    let mut diff = 0u8;
    for (left, right) in expected.iter().zip(provided.iter()) {
        diff |= left ^ right;
    }
    diff == 0
}

/// Token configurado do hub (`--mesh-token`), se houver um valor não vazio.
fn configured_mesh_token(state: &AppState) -> Option<&str> {
    state
        .mesh
        .token
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
}

/// Guard **fail closed**: sem token configurado a rota fica fechada (401); com token configurado
/// exige o header `x-mesh-token` correto. Query `?token=` nunca autentica.
pub(crate) fn require_configured_token(
    state: &AppState,
    headers: &HeaderMap,
) -> Option<(StatusCode, Json<Value>)> {
    let Some(expected) = configured_mesh_token(state) else {
        return Some((
            StatusCode::UNAUTHORIZED,
            Json(json!({"error":"unauthorized"})),
        ));
    };
    let provided = headers
        .get("x-mesh-token")
        .and_then(|v| v.to_str().ok())
        .unwrap_or("");
    if !constant_time_eq(expected, provided) {
        return Some((
            StatusCode::UNAUTHORIZED,
            Json(json!({"error":"unauthorized"})),
        ));
    }
    None
}

/// Layer do guard: roda **antes** dos extractors de body, então `POST` sem corpo/inválido sem
/// token responde `401`, nunca `400`/`415`.
pub(crate) async fn require_configured_token_layer(
    State(state): State<AppState>,
    request: axum::extract::Request,
    next: axum::middleware::Next,
) -> Response {
    if let Some((status, Json(body))) = require_configured_token(&state, request.headers()) {
        return (status, Json(body)).into_response();
    }
    next.run(request).await
}

#[derive(Debug, Deserialize)]
struct MdnsAddressQuery {
    name: Option<String>,
}

/// `GET /mdns/address?name=<nome>` — A record gerenciado pelo bloco `mdns` do `--config`.
///
/// Auth exclusivamente por `x-mesh-token` (header); token na query nunca autentica. Nome fora
/// do bloco ativo, bloco desligado e mDNS não configurado respondem o mesmo `404 not_found`:
/// distinguir os casos exporia a config a quem não tem token.
async fn mdns_address(
    State(state): State<AppState>,
    headers: HeaderMap,
    Query(query): Query<MdnsAddressQuery>,
) -> (StatusCode, Json<Value>) {
    if let Some(err) = require_mesh_token(&state, &headers) {
        return err;
    }
    let not_found = || (StatusCode::NOT_FOUND, Json(json!({"error": "not_found"})));
    let name = query.name.as_deref().map(str::trim).unwrap_or_default();
    if name.is_empty() {
        return not_found();
    }
    let manager = state.mdns.read().ok().and_then(|guard| guard.clone());
    let Some(manager) = manager else {
        return not_found();
    };
    let Some(address) = manager.address_of(name) else {
        return not_found();
    };
    let domain = state
        .mdns_config
        .read()
        .map(|config| config.domain.trim().to_string())
        .unwrap_or_default();
    (
        StatusCode::OK,
        Json(json!({
            "name": name,
            "fqdn": format!("{name}.{domain}"),
            "address": address,
            "domain": domain,
        })),
    )
}

async fn list_config_mappings(
    State(state): State<AppState>,
    headers: HeaderMap,
) -> (StatusCode, Json<Value>) {
    if let Some(err) = require_mesh_token(&state, &headers) {
        return err;
    }
    match crate::db::config_sync::list_mappings(&state.pool).await {
        Ok(items) => (StatusCode::OK, Json(json!({ "mappings": items }))),
        Err(e) => error_internal(&e),
    }
}

async fn upsert_config_mapping(
    State(state): State<AppState>,
    headers: HeaderMap,
    Json(body): Json<UpsertConfigMappingRequest>,
) -> (StatusCode, Json<Value>) {
    if let Some(err) = require_mesh_token(&state, &headers) {
        return err;
    }
    let provider = body.provider.trim().to_lowercase();
    let repo = body.repo.trim().to_string();
    let namespace = body.namespace.trim().to_string();
    let config_path = body.config_path.trim().to_string();
    if provider.is_empty() || repo.is_empty() || namespace.is_empty() {
        return (
            StatusCode::BAD_REQUEST,
            Json(json!({"error":"provider, repo and namespace are required"})),
        );
    }
    if provider != "github" {
        return (
            StatusCode::BAD_REQUEST,
            Json(json!({"error":"unsupported provider (only 'github')"})),
        );
    }
    if repo.split('/').filter(|p| !p.is_empty()).count() != 2 {
        return (
            StatusCode::BAD_REQUEST,
            Json(json!({"error":"repo must be full_name owner/name"})),
        );
    }
    let config_path = if config_path.is_empty() {
        crate::repo_sync::DEFAULT_CONFIG_PATH.to_string()
    } else {
        config_path
    };
    let input = crate::db::config_sync::NewConfigRepoMapping {
        provider: &provider,
        repo: &repo,
        namespace: &namespace,
        config_path: &config_path,
        enabled: body.enabled,
    };
    match crate::db::config_sync::upsert_mapping(&state.pool, &input).await {
        Ok(mapping) => (
            StatusCode::OK,
            Json(serde_json::to_value(mapping).unwrap_or_else(|_| json!({"ok":true}))),
        ),
        Err(e) => error_internal(&e),
    }
}

async fn delete_config_mapping(
    State(state): State<AppState>,
    headers: HeaderMap,
    Path(id): Path<i64>,
) -> (StatusCode, Json<Value>) {
    if let Some(err) = require_mesh_token(&state, &headers) {
        return err;
    }
    match crate::db::config_sync::delete_mapping(&state.pool, id).await {
        Ok(true) => (StatusCode::OK, Json(json!({"deleted": true, "id": id}))),
        Ok(false) => (
            StatusCode::NOT_FOUND,
            Json(json!({"error":"not_found", "id": id})),
        ),
        Err(e) => error_internal(&e),
    }
}

async fn sync_github_config(
    State(state): State<AppState>,
    headers: HeaderMap,
    Json(payload): Json<Value>,
) -> (StatusCode, Json<Value>) {
    if let Some(err) = require_mesh_token(&state, &headers) {
        return err;
    }
    let client = reqwest::Client::builder()
        .timeout(std::time::Duration::from_secs(20))
        .redirect(reqwest::redirect::Policy::limited(5))
        .user_agent("event-hub")
        .build()
        .unwrap_or_else(|_| state.http.clone());
    let fetcher = crate::repo_sync::GithubConfigFetcher::from_env(client);
    match crate::repo_sync::sync_github_push(&state.pool, &fetcher, &payload).await {
        Ok(outcome) => {
            let status = match (outcome.status.as_str(), outcome.reason.as_deref()) {
                ("error", Some("apply_failed")) => StatusCode::BAD_REQUEST,
                ("error", Some("config_not_found")) => StatusCode::NOT_FOUND,
                ("error", Some("fetch_failed")) => StatusCode::BAD_GATEWAY,
                _ => StatusCode::OK,
            };
            (
                status,
                Json(
                    serde_json::to_value(outcome).unwrap_or_else(|_| json!({"error":"serialize"})),
                ),
            )
        }
        Err(e) => (
            StatusCode::BAD_REQUEST,
            Json(json!({"error": e.to_string()})),
        ),
    }
}

fn error_internal(error: &dyn std::fmt::Display) -> (StatusCode, Json<Value>) {
    (
        StatusCode::INTERNAL_SERVER_ERROR,
        Json(json!({ "error": error.to_string() })),
    )
}

pub(crate) fn json_status<T: Serialize>(
    status: StatusCode,
    value: &T,
) -> (StatusCode, Json<Value>) {
    match serde_json::to_value(value) {
        Ok(value) => (status, Json(value)),
        Err(e) => {
            error!("failure to serializar response: {}", e);
            error_internal(&e)
        }
    }
}

async fn health(State(state): State<AppState>) -> impl IntoResponse {
    let uptime_s = (Utc::now() - state.started).num_seconds().max(0);
    Json(json!({
        "ok": true,
        "version": env!("CARGO_PKG_VERSION"),
        "uptime_s": uptime_s
    }))
}

async fn update_info() -> impl IntoResponse {
    let config_env = std::env::var("HUB_UPDATE_CONFIG").ok().filter(|v| !v.trim().is_empty());
    let config = config_env.clone()
        .or_else(|| {
            ["/data/events.json", "/opt/stacks/anime2/events.json"]
                .into_iter()
                .find(|p| std::path::Path::new(p).is_file())
                .map(str::to_string)
        });
    let config_candidates: Vec<String> = [
        config_env,
        Some("/opt/stacks/anime2/events.json".to_string()),
        Some("/data/events.json".to_string()),
    ].into_iter().flatten().collect();
    let pipeline = std::env::var("HUB_UPDATE_PIPELINE")
        .ok()
        .filter(|v| !v.trim().is_empty())
        .unwrap_or_else(|| "nervature-release".to_string());
    let environment = std::env::var("HUB_UPDATE_ENVIRONMENT")
        .ok()
        .filter(|v| !v.trim().is_empty())
        .unwrap_or_else(|| "release".to_string());
    let namespace = std::env::var("HUB_UPDATE_NAMESPACE")
        .ok()
        .filter(|v| !v.trim().is_empty())
        .or_else(|| std::env::var("DEPLOY_PROJECT").ok().filter(|v| !v.trim().is_empty()))
        .unwrap_or_else(|| "anime2".to_string());
    Json(json!({
        "version": env!("CARGO_PKG_VERSION"),
        "hub_update": {
            "pipeline": pipeline,
            "environment": environment,
            "namespace": namespace,
            "config": config,
            "config_candidates": config_candidates,
        }
    }))
}

#[derive(Clone, Debug, PartialEq, Eq)]
enum LogActor {
    Admin,
    Service(String),
}

type LogApiError = (StatusCode, Json<Value>);

fn log_json_error(status: StatusCode, error: &str) -> LogApiError {
    (status, Json(json!({ "error": error })))
}

fn log_invalid(index: usize, reason: &str) -> LogApiError {
    (
        StatusCode::BAD_REQUEST,
        Json(json!({
            "error": "invalid_log",
            "index": index,
            "reason": reason
        })),
    )
}

fn log_internal_error() -> LogApiError {
    log_json_error(StatusCode::INTERNAL_SERVER_ERROR, "internal_error")
}

/// Auth dos logs: `x-mesh-token` (admin) => escopo All; `x-log-token` => escopo Service.
/// Fail-closed: sem admin configurado e sem log token válido devolve `None` (401).
fn log_actor(state: &AppState, headers: &HeaderMap) -> Option<LogActor> {
    if let Some(expected) = configured_mesh_token(state) {
        let provided = headers
            .get("x-mesh-token")
            .and_then(|value| value.to_str().ok())
            .unwrap_or("");
        if !provided.is_empty() && constant_time_eq(expected, provided) {
            return Some(LogActor::Admin);
        }
    }
    let provided = headers
        .get("x-log-token")
        .and_then(|value| value.to_str().ok())
        .unwrap_or("");
    if !provided.is_empty() {
        if let Some(service) = state.logs.authenticate(provided) {
            return Some(LogActor::Service(service));
        }
    }
    None
}

#[derive(Debug, Default, Deserialize)]
struct LogsQuery {
    service: Option<String>,
    module: Option<String>,
    level: Option<String>,
    since: Option<String>,
    until: Option<String>,
    q: Option<String>,
    trace_id: Option<String>,
    container: Option<String>,
    limit: Option<String>,
    cursor: Option<String>,
    order: Option<String>,
    after: Option<String>,
}

fn clean_log_opt(value: Option<String>) -> Option<String> {
    value.filter(|item| !item.is_empty())
}

fn parse_log_filter(query: &LogsQuery) -> Result<LogFilter, LogApiError> {
    let level = match clean_log_opt(query.level.clone()) {
        Some(level) => {
            if !is_canonical_level(&level) {
                return Err(log_json_error(StatusCode::BAD_REQUEST, "invalid_level"));
            }
            Some(level)
        }
        None => None,
    };
    let since = match clean_log_opt(query.since.clone()) {
        Some(raw) => Some(
            normalize_ts(&raw)
                .map_err(|_| log_json_error(StatusCode::BAD_REQUEST, "invalid_time"))?,
        ),
        None => None,
    };
    let until = match clean_log_opt(query.until.clone()) {
        Some(raw) => Some(
            normalize_ts(&raw)
                .map_err(|_| log_json_error(StatusCode::BAD_REQUEST, "invalid_time"))?,
        ),
        None => None,
    };
    Ok(LogFilter {
        service: clean_log_opt(query.service.clone()),
        module: clean_log_opt(query.module.clone()),
        level,
        since,
        until,
        q: clean_log_opt(query.q.clone()),
        trace_id: clean_log_opt(query.trace_id.clone()),
        container: clean_log_opt(query.container.clone()),
    })
}

fn parse_log_limit(raw: Option<&str>, default: usize, max: usize) -> Result<usize, LogApiError> {
    let Some(raw) = raw.map(str::trim).filter(|value| !value.is_empty()) else {
        return Ok(default);
    };
    let parsed: i64 = raw
        .parse()
        .map_err(|_| log_json_error(StatusCode::BAD_REQUEST, "invalid_limit"))?;
    Ok(parsed.clamp(1, max as i64) as usize)
}

fn parse_log_cursor(raw: Option<&str>) -> Result<Option<i64>, LogApiError> {
    let Some(raw) = raw.map(str::trim).filter(|value| !value.is_empty()) else {
        return Ok(None);
    };
    raw.parse::<i64>()
        .map(Some)
        .map_err(|_| log_json_error(StatusCode::BAD_REQUEST, "invalid_cursor"))
}

fn parse_log_order(raw: Option<&str>) -> Result<LogOrder, LogApiError> {
    match raw.map(str::trim).filter(|value| !value.is_empty()) {
        None => Ok(LogOrder::Desc),
        Some(value) if value.eq_ignore_ascii_case("desc") => Ok(LogOrder::Desc),
        Some(value) if value.eq_ignore_ascii_case("asc") => Ok(LogOrder::Asc),
        Some(_) => Err(log_json_error(StatusCode::BAD_REQUEST, "invalid_order")),
    }
}

fn resolve_log_read_service(
    actor: LogActor,
    requested: Option<String>,
) -> Result<Option<String>, LogApiError> {
    match actor {
        LogActor::Admin => Ok(requested),
        LogActor::Service(service) => {
            if let Some(requested) = requested {
                if requested != service {
                    return Err(log_json_error(StatusCode::FORBIDDEN, "forbidden_service"));
                }
            }
            Ok(Some(service))
        }
    }
}

fn parse_log_payload(text: &str) -> Result<Vec<Value>, LogApiError> {
    let trimmed = text.trim();
    if trimmed.is_empty() {
        return Err(log_invalid(0, "empty_body"));
    }
    match serde_json::from_str::<Value>(trimmed) {
        Ok(value @ Value::Object(_)) => Ok(vec![value]),
        Ok(Value::Array(items)) => Ok(items),
        Ok(_) => Err(log_invalid(0, "invalid_record")),
        Err(_) => {
            let mut records = Vec::new();
            for line in trimmed.lines() {
                let line = line.trim();
                if line.is_empty() {
                    continue;
                }
                let value: Value = serde_json::from_str(line)
                    .map_err(|_| log_invalid(records.len(), "invalid_json"))?;
                if !value.is_object() {
                    return Err(log_invalid(records.len(), "invalid_record"));
                }
                records.push(value);
            }
            if records.is_empty() {
                Err(log_invalid(0, "invalid_json"))
            } else {
                Ok(records)
            }
        }
    }
}

fn compile_log_draft(
    actor: &LogActor,
    index: usize,
    value: &Value,
) -> Result<LogDraft, LogApiError> {
    let Some(obj) = value.as_object() else {
        return Err(log_invalid(index, "invalid_record"));
    };

    let service = match actor {
        LogActor::Admin => match obj.get("service") {
            Some(Value::String(service)) if !service.trim().is_empty() => {
                if service.len() > MAX_SERVICE_BYTES {
                    return Err(log_invalid(index, "service_too_long"));
                }
                service.clone()
            }
            None | Some(Value::Null) | Some(Value::String(_)) => {
                return Err(log_json_error(StatusCode::BAD_REQUEST, "missing_service"));
            }
            Some(_) => return Err(log_invalid(index, "invalid_service")),
        },
        LogActor::Service(token_service) => match obj.get("service") {
            None | Some(Value::Null) => token_service.clone(),
            Some(Value::String(service)) if service.trim().is_empty() => token_service.clone(),
            Some(Value::String(service)) => {
                if service != token_service {
                    return Err(log_json_error(StatusCode::FORBIDDEN, "forbidden_service"));
                }
                if service.len() > MAX_SERVICE_BYTES {
                    return Err(log_invalid(index, "service_too_long"));
                }
                service.clone()
            }
            Some(_) => return Err(log_invalid(index, "invalid_service")),
        },
    };

    let module = match obj.get("module") {
        Some(Value::String(module)) => {
            if module.trim().is_empty() {
                return Err(log_invalid(index, "missing_module"));
            }
            if module.len() > MAX_MODULE_BYTES {
                return Err(log_invalid(index, "module_too_long"));
            }
            module.clone()
        }
        None | Some(Value::Null) => return Err(log_invalid(index, "missing_module")),
        Some(_) => return Err(log_invalid(index, "invalid_module")),
    };

    let raw_level = match obj.get("level") {
        Some(Value::String(level)) => level,
        None | Some(Value::Null) => return Err(log_invalid(index, "missing_level")),
        Some(_) => return Err(log_invalid(index, "invalid_level")),
    };
    let level = canonicalize_level(raw_level)
        .ok_or_else(|| log_invalid(index, "invalid_level"))?
        .to_string();

    let message = match obj.get("message") {
        Some(Value::String(message)) => {
            if message.is_empty() {
                return Err(log_invalid(index, "missing_message"));
            }
            if message.len() > MAX_MESSAGE_BYTES {
                return Err(log_invalid(index, "message_too_long"));
            }
            message.clone()
        }
        None | Some(Value::Null) => return Err(log_invalid(index, "missing_message")),
        Some(_) => return Err(log_invalid(index, "invalid_message")),
    };

    let ts = match obj.get("ts") {
        None | Some(Value::Null) => db::now(),
        Some(Value::String(raw)) => {
            normalize_ts(raw).map_err(|_| log_invalid(index, "invalid_ts"))?
        }
        Some(_) => return Err(log_invalid(index, "invalid_ts")),
    };

    let trace_id = match obj.get("trace_id") {
        None | Some(Value::Null) => None,
        Some(Value::String(trace_id)) => {
            if trace_id.len() > MAX_TRACE_ID_BYTES {
                return Err(log_invalid(index, "trace_id_too_long"));
            }
            Some(trace_id.clone())
        }
        Some(_) => return Err(log_invalid(index, "invalid_trace_id")),
    };

    let container = match obj.get("container") {
        None | Some(Value::Null) => None,
        Some(Value::String(container)) => {
            if container.len() > MAX_CONTAINER_BYTES {
                return Err(log_invalid(index, "container_too_long"));
            }
            Some(container.clone())
        }
        Some(_) => return Err(log_invalid(index, "invalid_container")),
    };

    let attrs = match obj.get("attrs") {
        None | Some(Value::Null) => Value::Object(Map::new()),
        Some(Value::Object(map)) => {
            if map.len() > MAX_ATTR_KEYS {
                return Err(log_invalid(index, "too_many_attrs"));
            }
            let attrs = Value::Object(map.clone());
            let size = serde_json::to_vec(&attrs)
                .map(|bytes| bytes.len())
                .unwrap_or(usize::MAX);
            if size > MAX_ATTRS_JSON_BYTES {
                return Err(log_invalid(index, "attrs_too_large"));
            }
            attrs
        }
        Some(_) => return Err(log_invalid(index, "invalid_attrs")),
    };

    Ok(LogDraft {
        ts,
        service,
        module,
        level,
        message,
        trace_id,
        container,
        attrs,
    })
}

async fn post_logs(State(state): State<AppState>, headers: HeaderMap, body: Bytes) -> Response {
    let Some(actor) = log_actor(&state, &headers) else {
        return log_json_error(StatusCode::UNAUTHORIZED, "unauthorized").into_response();
    };
    let Ok(text) = std::str::from_utf8(&body) else {
        return log_invalid(0, "invalid_json").into_response();
    };
    let records = match parse_log_payload(text) {
        Ok(records) => records,
        Err(err) => return err.into_response(),
    };
    if records.len() > MAX_BATCH {
        return log_json_error(StatusCode::BAD_REQUEST, "batch_too_large").into_response();
    }
    let mut drafts = Vec::with_capacity(records.len());
    for (index, value) in records.iter().enumerate() {
        match compile_log_draft(&actor, index, value) {
            Ok(draft) => drafts.push(draft),
            Err(err) => return err.into_response(),
        }
    }
    let accepted = drafts.len();
    match LogStore::new(state.pool.clone()).insert_batch(drafts).await {
        Ok(_) => (StatusCode::ACCEPTED, Json(json!({ "accepted": accepted }))).into_response(),
        Err(error) => {
            error!(error = %error, "logs: falha ao gravar lote");
            log_internal_error().into_response()
        }
    }
}

async fn list_logs(
    State(state): State<AppState>,
    headers: HeaderMap,
    Query(query): Query<LogsQuery>,
) -> Response {
    let Some(actor) = log_actor(&state, &headers) else {
        return log_json_error(StatusCode::UNAUTHORIZED, "unauthorized").into_response();
    };
    let mut filter = match parse_log_filter(&query) {
        Ok(filter) => filter,
        Err(err) => return err.into_response(),
    };
    let cursor = match parse_log_cursor(query.cursor.as_deref()) {
        Ok(cursor) => cursor,
        Err(err) => return err.into_response(),
    };
    let limit = match parse_log_limit(query.limit.as_deref(), DEFAULT_LIST_LIMIT, MAX_LIST_LIMIT) {
        Ok(limit) => limit,
        Err(err) => return err.into_response(),
    };
    let order = match parse_log_order(query.order.as_deref()) {
        Ok(order) => order,
        Err(err) => return err.into_response(),
    };
    filter.service = match resolve_log_read_service(actor, filter.service.take()) {
        Ok(service) => service,
        Err(err) => return err.into_response(),
    };
    match LogStore::new(state.pool.clone())
        .query_page(&filter, cursor, limit, order)
        .await
    {
        Ok(page) => (StatusCode::OK, Json(page)).into_response(),
        Err(error) => {
            error!(error = %error, "logs: falha na consulta");
            log_internal_error().into_response()
        }
    }
}

async fn export_logs(
    State(state): State<AppState>,
    headers: HeaderMap,
    Query(query): Query<LogsQuery>,
) -> Response {
    let Some(actor) = log_actor(&state, &headers) else {
        return log_json_error(StatusCode::UNAUTHORIZED, "unauthorized").into_response();
    };
    let mut filter = match parse_log_filter(&query) {
        Ok(filter) => filter,
        Err(err) => return err.into_response(),
    };
    let cursor = match parse_log_cursor(query.cursor.as_deref()) {
        Ok(cursor) => cursor,
        Err(err) => return err.into_response(),
    };
    let limit = match parse_log_limit(
        query.limit.as_deref(),
        DEFAULT_EXPORT_LIMIT,
        MAX_EXPORT_LIMIT,
    ) {
        Ok(limit) => limit,
        Err(err) => return err.into_response(),
    };
    let order = match parse_log_order(query.order.as_deref()) {
        Ok(order) => order,
        Err(err) => return err.into_response(),
    };
    filter.service = match resolve_log_read_service(actor, filter.service.take()) {
        Ok(service) => service,
        Err(err) => return err.into_response(),
    };
    let rows = match LogStore::new(state.pool.clone())
        .query_rows(&filter, cursor, limit, order)
        .await
    {
        Ok(rows) => rows,
        Err(error) => {
            error!(error = %error, "logs: falha no export");
            return log_internal_error().into_response();
        }
    };
    let mut body = String::new();
    for row in rows {
        let message: String = row
            .message
            .chars()
            .map(|ch| if ch == '\r' || ch == '\n' { ' ' } else { ch })
            .collect();
        body.push_str(&format!(
            "[{}] [{}] {} {}\n",
            row.ts,
            row.module.to_uppercase(),
            row.level.to_uppercase(),
            message
        ));
    }
    let mut response = body.into_response();
    let response_headers = response.headers_mut();
    response_headers.insert(
        CONTENT_TYPE,
        HeaderValue::from_static("text/plain; charset=utf-8"),
    );
    response_headers.insert(
        CONTENT_DISPOSITION,
        HeaderValue::from_static("attachment; filename=\"logs.log\""),
    );
    response
}

struct LogStreamState {
    store: LogStore,
    filter: LogFilter,
    cursor: i64,
    queue: std::collections::VecDeque<crate::logstore::LogRecord>,
    interval: tokio::time::Interval,
}

async fn stream_logs(
    State(state): State<AppState>,
    headers: HeaderMap,
    Query(query): Query<LogsQuery>,
) -> Response {
    let Some(actor) = log_actor(&state, &headers) else {
        return log_json_error(StatusCode::UNAUTHORIZED, "unauthorized").into_response();
    };
    let mut filter = match parse_log_filter(&query) {
        Ok(filter) => filter,
        Err(err) => return err.into_response(),
    };
    let after = if let Some(raw) = query
        .after
        .as_deref()
        .map(str::trim)
        .filter(|value| !value.is_empty())
    {
        match raw.parse::<i64>() {
            Ok(id) => Some(id),
            Err(_) => {
                return log_json_error(StatusCode::BAD_REQUEST, "invalid_cursor").into_response()
            }
        }
    } else if let Some(raw) = headers
        .get("last-event-id")
        .and_then(|value| value.to_str().ok())
        .map(str::trim)
        .filter(|value| !value.is_empty())
    {
        match raw.parse::<i64>() {
            Ok(id) => Some(id),
            Err(_) => {
                return log_json_error(StatusCode::BAD_REQUEST, "invalid_cursor").into_response()
            }
        }
    } else {
        None
    };
    filter.service = match resolve_log_read_service(actor, filter.service.take()) {
        Ok(service) => service,
        Err(err) => return err.into_response(),
    };
    let store = LogStore::new(state.pool.clone());
    let cursor = match after {
        Some(cursor) => cursor,
        None => match store.max_id().await {
            Ok(max) => max,
            Err(error) => {
                error!(error = %error, "logs: falha ao ler max id do stream");
                0
            }
        },
    };
    let ready = json!({ "cursor": cursor }).to_string();
    let abertura = futures_util::stream::once(async move {
        Ok::<_, Infallible>(Event::default().event("ready").data(ready))
    });
    let mut interval = tokio::time::interval(Duration::from_millis(200));
    interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    interval.tick().await;
    let stream_state = LogStreamState {
        store,
        filter,
        cursor,
        queue: std::collections::VecDeque::new(),
        interval,
    };
    let ao_vivo = futures_util::stream::unfold(stream_state, |mut stream_state| async move {
        loop {
            if let Some(log) = stream_state.queue.pop_front() {
                let data = serde_json::to_string(&log).unwrap_or_default();
                let event = Event::default()
                    .event("log")
                    .id(log.id.to_string())
                    .data(data);
                return Some((Ok::<_, Infallible>(event), stream_state));
            }
            match stream_state
                .store
                .fetch_after(&stream_state.filter, stream_state.cursor, 200)
                .await
            {
                Ok(rows) if !rows.is_empty() => {
                    for log in rows {
                        if log.id > stream_state.cursor {
                            stream_state.cursor = log.id;
                        }
                        stream_state.queue.push_back(log);
                    }
                    continue;
                }
                Ok(_) => {
                    stream_state.interval.tick().await;
                }
                Err(error) => {
                    error!(error = %error, "logs: falha no stream SSE");
                    let data = json!({ "error": "internal_error" }).to_string();
                    let event = Event::default().event("error").data(data);
                    stream_state.interval.tick().await;
                    return Some((Ok(event), stream_state));
                }
            }
        }
    });
    let mut response = Sse::new(abertura.chain(ao_vivo))
        .keep_alive(
            KeepAlive::new()
                .interval(Duration::from_secs(15))
                .text("ping"),
        )
        .into_response();
    let response_headers = response.headers_mut();
    response_headers.insert(CACHE_CONTROL, HeaderValue::from_static("no-cache"));
    response_headers.insert("x-accel-buffering", HeaderValue::from_static("no"));
    response_headers.insert(CONTENT_TYPE, HeaderValue::from_static("text/event-stream"));
    response
}

/// Process-wide readiness for `GET /ready`: flipped to `true` only after boot completes
/// (scheduler armed, stream journal writer up, workers running) and back to `false` at the
/// start of shutdown. A process static rather than an `AppState` field — readiness belongs
/// to the process (one hub per process), and the dozens of test-built states stay untouched.
static READY: AtomicBool = AtomicBool::new(false);

/// Marks the hub ready/not-ready for `GET /ready`. The binary calls this at boot completion
/// and at shutdown start; tests call it to stand up a ready router.
pub fn set_ready(ready: bool) {
    READY.store(ready, Ordering::Relaxed);
}

/// Whether the hub currently reports itself ready (see [`set_ready`]).
pub fn is_ready() -> bool {
    READY.load(Ordering::Relaxed)
}

/// Readiness gate for smooth deploys: 200 only when boot completed (`set_ready(true)`, which
/// implies scheduler/journal armed) and the pool answers `SELECT 1` within 1s; 503 with a
/// `reason` otherwise. `/health` stays the constant liveness probe — this one is the
/// "deploy finished, safe to send traffic" signal. No auth, same regime as `/health`.
async fn ready(State(state): State<AppState>) -> impl IntoResponse {
    if !is_ready() {
        return (
            StatusCode::SERVICE_UNAVAILABLE,
            Json(json!({ "ready": false, "reason": "hub not ready" })),
        )
            .into_response();
    }
    let probe = tokio::time::timeout(
        Duration::from_millis(900),
        sqlx::query_scalar::<_, i64>("SELECT 1").fetch_one(&state.pool),
    )
    .await;
    match probe {
        Ok(Ok(_)) => (
            StatusCode::OK,
            Json(json!({ "ready": true, "version": env!("CARGO_PKG_VERSION") })),
        )
            .into_response(),
        Ok(Err(e)) => (
            StatusCode::SERVICE_UNAVAILABLE,
            Json(json!({
                "ready": false,
                "reason": format!("database unavailable: {e}"),
            })),
        )
            .into_response(),
        Err(_) => (
            StatusCode::SERVICE_UNAVAILABLE,
            Json(json!({ "ready": false, "reason": "database probe timed out" })),
        )
            .into_response(),
    }
}

/// A pagina do dashboard (HTML unico, sem build de front). O JS dela chama `/status`.
async fn dashboard() -> impl IntoResponse {
    (
        [(axum::http::header::CACHE_CONTROL, "no-store")],
        Html(crate::dashboard::HTML),
    )
}

/// Estado dos pontos de conexao do hub: topics/subscribers + probe de cada destino AGORA.
async fn status(State(state): State<AppState>) -> impl IntoResponse {
    match crate::dashboard::status(
        &state.pool,
        &state.http,
        state.started,
        env!("CARGO_PKG_VERSION"),
    )
    .await
    {
        Ok(mut value) => {
            if let Some(map) = value.as_object_mut() {
                // Presença do stream medida em memória (o `/status` não pode sondar conexão SSE).
                map.insert("stream".to_string(), state.stream.presence().to_json());
                if let Some(ctx) = state.executor.as_ref() {
                    let c = &ctx.config;
                    let limits = c.limits.read().unwrap_or_else(|e| e.into_inner()).clone();
                    map.insert(
                        "executor".to_string(),
                        json!({
                            "image": c.image,
                            "memory_mb": limits.memory_mb,
                            "cpus": limits.cpus,
                        }),
                    );
                }
            }
            (StatusCode::OK, Json(value))
        }
        Err(e) => {
            error!("falha ao montar /status: {e}");
            error_internal(&e)
        }
    }
}

#[derive(Debug, Deserialize)]
struct ExecutorLimitsUpdate {
    memory_mb: Option<u64>,
    cpus: Option<f64>,
}

async fn get_executor_config(State(state): State<AppState>) -> impl IntoResponse {
    let Some(ctx) = state.executor.as_ref() else {
        return (
            StatusCode::SERVICE_UNAVAILABLE,
            Json(json!({ "error": "executor not configured" })),
        );
    };
    let limits = ctx
        .config
        .limits
        .read()
        .unwrap_or_else(|e| e.into_inner())
        .clone();
    (
        StatusCode::OK,
        Json(json!({
            "image": ctx.config.image,
            "memory_mb": limits.memory_mb,
            "cpus": limits.cpus,
        })),
    )
}

async fn put_executor_config(
    State(state): State<AppState>,
    Json(body): Json<ExecutorLimitsUpdate>,
) -> impl IntoResponse {
    let Some(ctx) = state.executor.as_ref() else {
        return (
            StatusCode::SERVICE_UNAVAILABLE,
            Json(json!({ "error": "executor not configured" })),
        );
    };
    let cpus = body.cpus.filter(|v| v.is_finite() && *v > 0.0);
    let memory_mb = body.memory_mb.filter(|v| *v > 0);
    let new_limits = crate::destinations::ExecutorLimits { memory_mb, cpus };
    *ctx.config.limits.write().unwrap_or_else(|e| e.into_inner()) = new_limits.clone();
    (
        StatusCode::OK,
        Json(json!({
            "ok": true,
            "image": ctx.config.image,
            "memory_mb": new_limits.memory_mb,
            "cpus": new_limits.cpus,
        })),
    )
}

async fn metrics(State(state): State<AppState>) -> impl IntoResponse {
    match coletar_metrics(&state.pool).await {
        Ok(value) => (StatusCode::OK, Json(value)),
        Err(e) => {
            error!("failure to coletar metrics: {}", e);
            error_internal(&e)
        }
    }
}

/// Text exposition Prometheus 0.0.4. Reaproveita `coletar_metrics`: nenhuma query nova,
/// nenhuma mudança no `/metrics` JSON. Formatação pura em `metrics_prometheus`.
async fn metrics_prometheus(State(state): State<AppState>) -> Response {
    match coletar_metrics(&state.pool).await {
        Ok(value) => (
            StatusCode::OK,
            [(
                CONTENT_TYPE,
                HeaderValue::from_static("text/plain; version=0.0.4; charset=utf-8"),
            )],
            crate::metrics_prometheus::to_prometheus(&value),
        )
            .into_response(),
        Err(e) => {
            error!("failure to coletar metrics for prometheus: {}", e);
            error_internal(&e).into_response()
        }
    }
}

async fn coletar_metrics(pool: &SqlitePool) -> anyhow::Result<Value> {
    let events_total = db::count(pool, "SELECT COUNT(*) FROM events").await?;
    let attempts_total = db::count(pool, "SELECT COUNT(*) FROM attempts").await?;
    let topics = db::count(pool, "SELECT COUNT(*) FROM topics").await?;
    let subscribers = db::count(pool, "SELECT COUNT(*) FROM subscribers").await?;

    let mut deliveries = Map::new();
    for (status, total) in db::deliveries_por_status(pool).await? {
        deliveries.insert(status, json!(total));
    }

    let mut proxied = Map::new();
    for (destino, total) in db::proxied_por_destino(pool).await? {
        proxied.insert(destino, json!(total));
    }
    let proxied_total = db::count(pool, "SELECT COUNT(*) FROM proxied_requests").await?;

    Ok(json!({
        "events_total": events_total,
        "deliveries": Value::Object(deliveries),
        "attempts_total": attempts_total,
        "topics": topics,
        "subscribers": subscribers,
        "proxied_total": proxied_total,
        "proxied": Value::Object(proxied),
    }))
}

async fn create_topic(
    State(state): State<AppState>,
    Json(req): Json<NewTipoRequest>,
) -> impl IntoResponse {
    let name = req.name.trim().to_string();
    if name.is_empty() {
        return (
            StatusCode::BAD_REQUEST,
            Json(json!({ "error": "name obrigatorio" })),
        );
    }

    match db::create_topic(&state.pool, &name, req.description.as_deref()).await {
        Ok(topic) => {
            state.sinalizar_recarga();
            json_status(StatusCode::CREATED, &topic)
        }
        Err(e) => error_internal(&e),
    }
}

async fn list_topics(State(state): State<AppState>) -> impl IntoResponse {
    match db::list_topics(&state.pool).await {
        Ok(topics) => json_status(StatusCode::OK, &topics),
        Err(e) => error_internal(&e),
    }
}

async fn create_subscriber(
    State(state): State<AppState>,
    Path(topic): Path<String>,
    Json(req): Json<NewSubscriberRequest>,
) -> impl IntoResponse {
    let topic = match db::find_topic_por_name(&state.pool, &topic).await {
        Ok(Some(t)) => t,
        Ok(None) => {
            return (
                StatusCode::NOT_FOUND,
                Json(json!({ "error": "topic not_found" })),
            )
        }
        Err(e) => return error_internal(&e),
    };

    if let Err(mensagem) = validar_destination(&req) {
        return (StatusCode::BAD_REQUEST, Json(json!({ "error": mensagem })));
    }

    let sinks = match validar_outputs(&state.pool, &req).await {
        Ok(sinks) => sinks,
        Err(mensagem) => return (StatusCode::BAD_REQUEST, Json(json!({ "error": mensagem }))),
    };

    // Normalização: daqui pra frente `outputs` é a única fonte da verdade. O par legado é zerado
    // para o banco não guardar duas versões da mesma declaração (e o PATCH seguinte não parecer
    // ambíguo por causa de uma coluna que o chamador nem mandou).
    let mut req = req;
    req.output_kind = None;
    req.output_topic = None;
    req.outputs = if sinks.is_empty() {
        None
    } else {
        Some(sinks.clone())
    };

    match db::create_subscriber(&state.pool, topic.id, &req).await {
        Ok(subscriber) => {
            state.sinalizar_recarga();
            (
                StatusCode::CREATED,
                Json(json!({
                    "id": subscriber.id,
                    "topic_id": subscriber.topic_id,
                    "name": subscriber.name,
                    "url": subscriber.url,
                    "active": subscriber.active,
                    "max_attempts": subscriber.max_attempts,
                    "backoff_ms": subscriber.backoff_ms,
                    "kind": subscriber.kind,
                    "command": subscriber.command,
                    "timeout_ms": subscriber.timeout_ms,
                    "output_kind": subscriber.output_kind,
                    "output_topic": subscriber.output_topic,
                    "outputs": sinks,
                    "env": crate::models::normalize_env(&req.env),
                    "data_dir": subscriber.data_dir,
                })),
            )
        }
        Err(e) => error_internal(&e),
    }
}

// ---------------------------------------------------------------------------------------------
// Stream (SSE): fire-and-forget. Quem publica não espera resposta de ninguém, nada é gravado e
// não existe retry — o consumidor que perdeu uma mensagem ressincroniza por REST.
// ---------------------------------------------------------------------------------------------

#[derive(Debug, Deserialize)]
struct StreamQuery {
    /// Um tópico, ou vários separados por vírgula. Ausente = todos.
    topic: Option<String>,
}

fn parse_topics(raw: Option<&str>) -> Result<Vec<String>, String> {
    let Some(raw) = raw else {
        return Ok(Vec::new());
    };
    let mut topics: Vec<String> = Vec::new();
    for item in raw.split(',') {
        let name = item.trim();
        if name.is_empty() {
            continue;
        }
        if !crate::stream::valid_topic(name) {
            return Err(format!(
                "invalid topic '{name}': use letters, digits, '.', '_' or '-'"
            ));
        }
        if !topics.iter().any(|t| t == name) {
            topics.push(name.to_string());
        }
    }
    Ok(topics)
}

/// `GET /stream?topic=a` (repetido por vírgula) — mantém a conexão aberta e empurra cada mensagem
/// publicada no(s) tópico(s). Não há replay: conectar no meio do fluxo perde o que passou.
async fn stream_live(State(state): State<AppState>, Query(query): Query<StreamQuery>) -> Response {
    let topics = match parse_topics(query.topic.as_deref()) {
        Ok(topics) => topics,
        Err(e) => return (StatusCode::BAD_REQUEST, Json(json!({ "error": e }))).into_response(),
    };

    let connection = state.stream.connect(topics.clone());
    let ready = json!({
        "subscription": if topics.is_empty() { json!("*") } else { json!(topics) },
        "connections": state.stream.presence().connections,
        "hint": "live only: no replay, no retry — resync by REST",
    });
    let body_ready = serde_json::to_string(&ready).unwrap_or_default();

    let abertura = futures_util::stream::once(async move {
        Ok::<_, Infallible>(Event::default().event("ready").data(body_ready))
    });

    let ao_vivo = futures_util::stream::unfold(connection, |mut conexao| async move {
        loop {
            match conexao.rx.recv().await {
                Ok(message) => {
                    if !conexao.matches(&message.topic) {
                        continue;
                    }
                    let corpo = serde_json::to_string(&message.to_json()).unwrap_or_default();
                    let event = Event::default()
                        .event("message")
                        .id(message.seq.to_string())
                        .data(corpo);
                    return Some((Ok::<_, Infallible>(event), conexao));
                }
                Err(broadcast::error::RecvError::Lagged(skipped)) => {
                    let corpo = json!({
                        "skipped": skipped,
                        "hint": "the client fell behind; resync by REST",
                    })
                    .to_string();
                    let event = Event::default().event("lag").data(corpo);
                    return Some((Ok::<_, Infallible>(event), conexao));
                }
                Err(broadcast::error::RecvError::Closed) => return None,
            }
        }
    });

    let mut response = Sse::new(abertura.chain(ao_vivo))
        .keep_alive(
            KeepAlive::new()
                .interval(Duration::from_secs(15))
                .text("ping"),
        )
        .into_response();
    let headers = response.headers_mut();
    headers.insert(CACHE_CONTROL, HeaderValue::from_static("no-cache"));
    // O nginx bufferiza a resposta inteira por default; sem isto o SSE só chega no fim (nunca).
    headers.insert("x-accel-buffering", HeaderValue::from_static("no"));
    response
}

/// `POST /stream/{topic}` — um objeto = uma mensagem, um array = um lote. 202 sempre que o corpo
/// é válido, mesmo sem ninguém escutando: descartar é o desenho, não é erro.
async fn publish_stream(
    State(state): State<AppState>,
    Path(topic): Path<String>,
    headers: HeaderMap,
    uri: axum::http::Uri,
    body: Bytes,
) -> Response {
    let path_q = uri
        .path_and_query()
        .map(|pq| pq.as_str().to_string())
        .unwrap_or_else(|| format!("/stream/{topic}"));
    if let Some((status, json)) =
        maybe_proxy_to_leader(&state, &headers, axum::http::Method::POST, &path_q, &body).await
    {
        return (status, json).into_response();
    }
    if !crate::stream::valid_topic(&topic) {
        return (
            StatusCode::BAD_REQUEST,
            Json(json!({ "error": "invalid topic: use letters, digits, '.', '_' or '-'" })),
        )
            .into_response();
    }

    let texto = match std::str::from_utf8(&body) {
        Ok(texto) => texto,
        Err(_) => {
            return (
                StatusCode::BAD_REQUEST,
                Json(json!({ "error": "body is not valid UTF-8 JSON" })),
            )
                .into_response()
        }
    };

    let messages = match crate::stream::messages_from_stdout(texto) {
        Ok(messages) if messages.is_empty() => {
            return (
                StatusCode::BAD_REQUEST,
                Json(json!({ "error": "empty body: nothing to publish" })),
            )
                .into_response()
        }
        Ok(messages) => messages,
        Err(e) => return (StatusCode::BAD_REQUEST, Json(json!({ "error": e }))).into_response(),
    };

    let out = state.stream.publish_batch(&topic, messages);
    (
        StatusCode::ACCEPTED,
        Json(json!({
            "topic": topic,
            "published": out.published,
            "receivers": out.receivers,
            "dropped": out.dropped,
        })),
    )
        .into_response()
}

async fn stream_stats(State(state): State<AppState>) -> impl IntoResponse {
    Json(state.stream.presence().to_json())
}

// ---------------------------------------------------------------------------------------------
// POST /run — execução síncrona de um command.
//
// É o caminho de entrega sem a entrega: mesmo container descartável, mesma imagem, mesma rede,
// mesmo env forwarding e a mesma função de ciclo de vida (`destinations::command::execute`).
// Não existe tópico, subscriber, attempt nem retry — o chamador espera e recebe stdout/exit code.
// ---------------------------------------------------------------------------------------------

/// Corpo do `POST /run`. Tudo em `Value` para que cada violação tenha o seu 400, em vez do 422
/// genérico do extractor de `Json<T>`.
#[derive(Debug, Default, Deserialize)]
struct RunRequest {
    command: Option<Value>,
    event: Option<Value>,
    timeout_ms: Option<Value>,
}

#[derive(Debug)]
struct RunValidado {
    command: String,
    event: Map<String, Value>,
    timeout: Duration,
}

/// `^[a-z0-9][a-z0-9._-]*$`, 1..=64 chars. O nome vira `argv[1]` do runner, nunca passa por shell.
///
/// The implementation lives in `routes` so the config validation and this route share one rule.
fn validar_run(
    req: RunRequest,
    timeout_default_ms: u64,
    timeout_max_ms: u64,
) -> Result<RunValidado, String> {
    let command = match req.command {
        Some(Value::String(name)) if !name.is_empty() => name,
        Some(Value::String(_)) | None => return Err("command is required".to_string()),
        Some(_) => return Err("command must be a string".to_string()),
    };
    if !comando_valido(&command) {
        return Err("command invalid: use 1..64 chars matching ^[a-z0-9][a-z0-9._-]*$".to_string());
    }

    let event = match req.event {
        Some(Value::Object(event)) => event,
        Some(_) => return Err("event must be a JSON object".to_string()),
        None => return Err("event is required and must be a JSON object".to_string()),
    };

    let teto = timeout_max_ms.max(1);
    let default = timeout_default_ms.min(teto).max(1);
    let timeout = match req.timeout_ms {
        None => default,
        Some(Value::Number(number)) => match number.as_u64() {
            Some(ms) if ms > 0 => ms.min(teto),
            _ => return Err("timeout_ms must be a positive integer".to_string()),
        },
        Some(_) => return Err("timeout_ms must be a positive integer".to_string()),
    };

    Ok(RunValidado {
        command,
        event,
        timeout: Duration::from_millis(timeout.max(1)),
    })
}

/// `result`: stdout parseado quando é objeto ou array; qualquer outra coisa (texto, número,
/// JSON inválido, stdout vazio) vira `null`. O hub não conserta nem re-serializa o JSON do command.
fn resultado_do_stdout(stdout: &str) -> Value {
    match serde_json::from_str::<Value>(stdout) {
        Ok(value) if value.is_object() || value.is_array() => value,
        _ => Value::Null,
    }
}

/// Fim do stderr, em chars (o começo de um traceback é o que menos importa para quem pediu).
fn cauda(texto: &str, limite: usize) -> String {
    let chars: Vec<char> = texto.chars().collect();
    let total = chars.len();
    if total <= limite {
        return texto.to_string();
    }
    chars[total - limite..].iter().collect()
}

/// Único ponto que traduz o `ExecRun` (não é `Result`) em status do span.
fn executor_run_status(run: &command::ExecRun) -> &'static str {
    if run.error.is_some() || run.timed_out || run.code != Some(0) {
        "error"
    } else {
        "ok"
    }
}

/// W3C `traceparent` para o env do container; `None` sem opt-in/contexto válido.
fn traceparent_env(pair: Option<(String, String)>, flags: Option<u8>) -> Option<(String, String)> {
    match (pair, flags) {
        (Some((trace_id, span_id)), Some(flags)) => Some((
            "TRACEPARENT".to_string(),
            format!("00-{trace_id}-{span_id}-{flags:02x}"),
        )),
        _ => None,
    }
}

/// Preencha os campos do span depois do `execute`, sem mudar o contrato de `command::execute`.
fn record_executor_run(span: Option<&tracing::Span>, run: &command::ExecRun) {
    let Some(span) = span else {
        return;
    };
    let status = executor_run_status(run);
    span.record("status", status);
    if status == "error" {
        span.record("error.message", run.error.as_deref().unwrap_or(&run.detail));
    }
}

async fn run_command(State(state): State<AppState>, headers: HeaderMap, body: Bytes) -> Response {
    if let Some((status, json)) =
        maybe_proxy_to_leader(&state, &headers, axum::http::Method::POST, "/run", &body).await
    {
        return (status, json).into_response();
    }
    let Some(ctx) = state.executor.as_ref() else {
        return (
            StatusCode::SERVICE_UNAVAILABLE,
            Json(json!({ "error": "run unavailable: executor not configured" })),
        )
            .into_response();
    };

    if let Executor::Unavailable(motivo) = &ctx.executor {
        return (
            StatusCode::SERVICE_UNAVAILABLE,
            Json(json!({ "error": format!("docker unavailable: {motivo}") })),
        )
            .into_response();
    }

    let req: RunRequest = match serde_json::from_slice(&body) {
        Ok(req) => req,
        Err(e) => {
            return (
                StatusCode::BAD_REQUEST,
                Json(json!({ "error": format!("body is not valid JSON: {e}") })),
            )
                .into_response()
        }
    };

    let validado = match validar_run(req, ctx.config.timeout_ms, ctx.config.run_timeout_max_ms) {
        Ok(validado) => validado,
        Err(error) => {
            return (StatusCode::BAD_REQUEST, Json(json!({ "error": error }))).into_response()
        }
    };

    let event = Value::Object(validado.event);
    let run_id = command::novo_id_run();
    let mut env = vec![
        ("EVENT_HUB_EVENT_ID".to_string(), run_id),
        ("EVENT_HUB_ATTEMPT".to_string(), "1".to_string()),
        (
            "EVENT_HUB_EVENT".to_string(),
            serde_json::to_string(&event).unwrap_or_else(|_| "{}".to_string()),
        ),
    ];
    env.extend(command::env_do_executor(&ctx.config, &[]));

    // Span do cliente cobrindo a chamada Docker; o par W3C vem do contexto dele.
    let executor_span = crate::otel::executor_span(&validado.command);
    if let Some(span) = &executor_span {
        span.record("executor.image", ctx.config.image.as_str());
        let entered = span.enter();
        let pair = crate::otel::traceparent_pair();
        let flags = crate::otel::traceparent_flags();
        if let Some(env_pair) = traceparent_env(pair, flags) {
            env.push(env_pair);
        }
        drop(entered);
    }

    // Ruling: o executor é o dono único de `nervature.executor.task` e posta o span
    // em `POST /trace/spans/ingest`. O hub só propaga o TRACEPARENT; não cria nem
    // insere esse span no `docker run` (evita span duplicado e `phases_ms` dobrado).

    let run = command::execute(
        &ctx.executor,
        &ctx.config,
        &validado.command,
        &env,
        validado.timeout,
        command::Capture {
            stdout: true,
            stderr: true,
            combined: false,
        },
    )
    .instrument(executor_span.clone().unwrap_or_else(tracing::Span::none))
    .await;

    record_executor_run(executor_span.as_ref(), &run);

    tracing::info!(
        command = %validado.command,
        exit_code = ?run.code,
        ms = run.ms,
        timed_out = run.timed_out,
        "run"
    );

    // Falha de transporte: o comando não chegou a rodar (create/start/spawn). Timeout é outra
    // coisa: a execução começou, então vira 200 com `timed_out: true`.
    if let Some(error) = run.error {
        return (
            StatusCode::INTERNAL_SERVER_ERROR,
            Json(json!({ "error": error })),
        )
            .into_response();
    }

    let result = resultado_do_stdout(&run.stdout);
    (
        StatusCode::OK,
        Json(json!({
            "ok": run.code == Some(0),
            "command": validado.command,
            "exit_code": run.code,
            "timed_out": run.timed_out,
            "ms": run.ms,
            "stdout": run.stdout,
            "stderr": cauda(&run.stderr, 2000),
            "result": result,
        })),
    )
        .into_response()
}

#[cfg(test)]
mod otel_tests {
    use super::*;
    use crate::destinations::command::ExecRun;
    use std::sync::{Arc, Mutex};
    use tracing_subscriber::layer::SubscriberExt;

    fn run(code: Option<i32>, timed_out: bool, error: Option<&str>) -> ExecRun {
        ExecRun {
            code,
            stdout: String::new(),
            stderr: String::new(),
            detail: String::new(),
            ms: 1,
            timed_out,
            error: error.map(str::to_string),
            telemetry_json: None,
        }
    }

    #[test]
    fn executor_status_reflects_run_outcome() {
        assert_eq!(executor_run_status(&run(Some(0), false, None)), "ok");
        assert_eq!(executor_run_status(&run(Some(2), false, None)), "error");
        assert_eq!(executor_run_status(&run(None, true, None)), "error");
        assert_eq!(
            executor_run_status(&run(None, false, Some("docker create falhou"))),
            "error"
        );
    }

    #[test]
    fn traceparent_env_is_w3c_and_absent_without_pair() {
        assert!(traceparent_env(None, None).is_none());
        let trace_id = "a".repeat(32);
        let span_id = "b".repeat(16);
        assert!(traceparent_env(Some((trace_id.clone(), span_id.clone())), None).is_none());
        let (key, value) = traceparent_env(Some((trace_id.clone(), span_id.clone())), Some(1))
            .expect("env W3C amostrado");
        assert_eq!(key, "TRACEPARENT");
        assert_eq!(value, format!("00-{trace_id}-{span_id}-01"));
        let (_, value) =
            traceparent_env(Some((trace_id, span_id)), Some(0)).expect("env não amostrado");
        assert!(
            value.ends_with("-00"),
            "flags reais não foram propagados: {value}"
        );
    }

    #[derive(Clone, Debug)]
    struct Captured {
        event: &'static str,
        at: std::time::Instant,
        fields: Vec<(String, String)>,
    }

    #[derive(Default)]
    struct FieldVisitor(Vec<(String, String)>);

    impl tracing::field::Visit for FieldVisitor {
        fn record_str(&mut self, field: &tracing::field::Field, value: &str) {
            self.0.push((field.name().to_string(), value.to_string()));
        }

        fn record_debug(&mut self, field: &tracing::field::Field, value: &dyn std::fmt::Debug) {
            self.0
                .push((field.name().to_string(), format!("{value:?}")));
        }
    }

    #[derive(Clone, Default)]
    struct SpanCapture(Arc<Mutex<Vec<Captured>>>);

    impl tracing_subscriber::Layer<tracing_subscriber::Registry> for SpanCapture {
        fn on_new_span(
            &self,
            attrs: &tracing::span::Attributes<'_>,
            _id: &tracing::Id,
            _ctx: tracing_subscriber::layer::Context<'_, tracing_subscriber::Registry>,
        ) {
            let mut visitor = FieldVisitor::default();
            attrs.record(&mut visitor);
            self.0
                .lock()
                .unwrap_or_else(|p| p.into_inner())
                .push(Captured {
                    event: "new",
                    at: std::time::Instant::now(),
                    fields: visitor.0,
                });
        }

        fn on_record(
            &self,
            _id: &tracing::Id,
            values: &tracing::span::Record<'_>,
            _ctx: tracing_subscriber::layer::Context<'_, tracing_subscriber::Registry>,
        ) {
            let mut visitor = FieldVisitor::default();
            values.record(&mut visitor);
            self.0
                .lock()
                .unwrap_or_else(|p| p.into_inner())
                .push(Captured {
                    event: "record",
                    at: std::time::Instant::now(),
                    fields: visitor.0,
                });
        }

        fn on_close(
            &self,
            _id: tracing::Id,
            _ctx: tracing_subscriber::layer::Context<'_, tracing_subscriber::Registry>,
        ) {
            self.0
                .lock()
                .unwrap_or_else(|p| p.into_inner())
                .push(Captured {
                    event: "close",
                    at: std::time::Instant::now(),
                    fields: Vec::new(),
                });
        }
    }

    fn capture_recorded(run: ExecRun) -> Vec<Captured> {
        let capture = SpanCapture::default();
        let subscriber = tracing_subscriber::registry().with(capture.clone());
        tracing::subscriber::with_default(subscriber, || {
            let span = tracing::info_span!(
                "nervature.executor.run",
                "executor.command" = "cmd",
                "executor.image" = tracing::field::Empty,
                "status" = tracing::field::Empty,
                "error.message" = tracing::field::Empty,
            );
            record_executor_run(Some(&span), &run);
            drop(span);
        });
        let events = capture.0.lock().unwrap_or_else(|p| p.into_inner()).clone();
        events
    }

    fn assert_status(events: &[Captured], status: &str, message: Option<&str>) {
        let opened = events
            .iter()
            .find(|event| event.event == "new")
            .expect("span aberto");
        let closed = events
            .iter()
            .find(|event| event.event == "close")
            .expect("span fechado");
        assert!(closed.at > opened.at, "close anterior ao open");
        let recorded: Vec<&(String, String)> = events
            .iter()
            .filter(|event| event.event == "record")
            .flat_map(|event| event.fields.iter())
            .collect();
        assert!(
            recorded
                .iter()
                .any(|(name, value)| name == "status" && value == status),
            "status {status} ausente: {recorded:?}"
        );
        match message {
            Some(expected) => assert!(
                recorded
                    .iter()
                    .any(|(name, value)| name == "error.message" && value == expected),
                "error.message ausente: {recorded:?}"
            ),
            None => assert!(
                !recorded.iter().any(|(name, _)| name == "error.message"),
                "error.message não deveria existir: {recorded:?}"
            ),
        }
    }

    #[test]
    fn executor_span_records_status_and_error_outcomes() {
        assert_status(&capture_recorded(run(Some(0), false, None)), "ok", None);
        assert_status(
            &capture_recorded(run(Some(2), false, None)),
            "error",
            Some(""),
        );
        assert_status(&capture_recorded(run(None, true, None)), "error", Some(""));
        assert_status(
            &capture_recorded(run(None, false, Some("docker create falhou"))),
            "error",
            Some("docker create falhou"),
        );
    }
}

fn validar_destination(req: &NewSubscriberRequest) -> Result<(), String> {
    if let Some(data_dir) = req.data_dir.as_deref() {
        if !crate::routes::data_dir_valido(data_dir) {
            return Err(format!(
                "data_dir invalid '{data_dir}': use an absolute host path (e.g. /srv/data)"
            ));
        }
    }
    match req.kind.trim() {
        "webhook" => {
            let url = req.url.as_deref().map(str::trim).unwrap_or_default();
            if url.is_empty() {
                Err("url obrigatoria para kind=webhook".to_string())
            } else {
                Ok(())
            }
        }
        "command" => {
            let command = req.command.as_deref().map(str::trim).unwrap_or_default();
            if command.is_empty() {
                Err("command obrigatorio para kind=command".to_string())
            } else {
                Ok(())
            }
        }
        _ => Err("kind invalid: use 'webhook' or 'command'".to_string()),
    }
}

/// Outputs declarados do stdout do command (create/PATCH).
///
/// Aceita a lista nova (`outputs`) ou o par legado (`output_kind`/`output_topic`), nunca os dois.
/// A validação de forma mora em `outputs::from_request` (compartilhada com o reconcile do boot);
/// aqui só falta a existência dos tópicos, que exige banco: um `kind=event` para um tópico que não
/// existe cairia em `unclassified` silencioso, e essa falha silenciosa é o que queremos impedir.
async fn validar_outputs(
    pool: &SqlitePool,
    req: &NewSubscriberRequest,
) -> Result<Vec<crate::outputs::OutputSink>, String> {
    let sinks = crate::outputs::from_request(req)?;
    crate::outputs::validate_event_topics(pool, &sinks).await?;
    Ok(sinks)
}

const GROUP_HOPS_HEADER: &str = "x-mesh-group-hops";

fn group_hops(headers: &HeaderMap) -> u32 {
    headers
        .get(GROUP_HOPS_HEADER)
        .and_then(|v| v.to_str().ok())
        .and_then(|v| v.trim().parse::<u32>().ok())
        .unwrap_or(0)
}

/// For idle-only local actions (activity run_now, pipeline approve/reject):
/// self-wake locally when epoch is known; otherwise proxy to leader.
pub(crate) async fn ensure_local_or_proxy_to_leader(
    state: &AppState,
    headers: &HeaderMap,
    method: axum::http::Method,
    path_and_query: &str,
    body: &Bytes,
) -> Option<(StatusCode, Json<Value>)> {
    let gate = state.group_gate.as_ref()?;
    if !gate.config().enabled() || gate.allows_execution() {
        return None;
    }
    let epoch = gate.epoch();
    let has_known_epoch = gate.leader_node_id().is_some() || epoch > 0;
    if has_known_epoch && epoch > 0 {
        if gate.ensure_awake(epoch).is_ok() {
            return None;
        }
    }
    // No known epoch (or self-wake rejected) -> proxy to leader.
    maybe_proxy_to_leader(state, headers, method, path_and_query, body).await
}

async fn maybe_proxy_to_leader(
    state: &AppState,
    headers: &HeaderMap,
    method: axum::http::Method,
    path_and_query: &str,
    body: &Bytes,
) -> Option<(StatusCode, Json<Value>)> {
    let gate = state.group_gate.as_ref()?;
    if !gate.config().enabled() {
        return None;
    }
    if gate.allows_execution() {
        return None;
    }
    let hops = group_hops(headers);
    if hops >= 3 {
        return Some((
            StatusCode::from_u16(508).unwrap_or(StatusCode::LOOP_DETECTED),
            Json(json!({ "error": "group_proxy_loop" })),
        ));
    }
    let leader = gate.leader()?;
    let base = leader.public_url.trim().trim_end_matches('/');
    if base.is_empty() {
        return Some((
            StatusCode::SERVICE_UNAVAILABLE,
            Json(json!({ "error": "group_electing" })),
        ));
    }
    // Avoid proxy loop to self.
    if leader.node_id == gate.node_id() {
        return Some((
            StatusCode::SERVICE_UNAVAILABLE,
            Json(json!({ "error": "group_electing" })),
        ));
    }
    let url = format!("{base}{path_and_query}");
    let mut req = state.http.request(method.clone(), &url);
    // copy headers (best-effort) except host/content-length/hop header
    for (name, value) in headers.iter() {
        let n = name.as_str();
        if matches!(n, "host" | "content-length" | "connection") {
            continue;
        }
        if n.eq_ignore_ascii_case(GROUP_HOPS_HEADER) {
            continue;
        }
        req = req.header(name, value);
    }
    req = req.header(GROUP_HOPS_HEADER, (hops + 1).to_string());
    if let Some(token) = state
        .mesh
        .token
        .as_ref()
        .map(|s| s.trim())
        .filter(|s| !s.is_empty())
    {
        req = req.header("x-mesh-token", token);
    }
    if method != axum::http::Method::GET && method != axum::http::Method::HEAD {
        req = req.body(body.to_vec());
    }
    match req.send().await {
        Ok(upstream) => {
            let status =
                StatusCode::from_u16(upstream.status().as_u16()).unwrap_or(StatusCode::BAD_GATEWAY);
            let bytes = upstream.bytes().await.unwrap_or_default();
            let value = serde_json::from_slice::<Value>(&bytes)
                .unwrap_or_else(|_| json!({"raw": String::from_utf8_lossy(&bytes).to_string()}));
            Some((status, Json(value)))
        }
        Err(e) => Some((
            StatusCode::BAD_GATEWAY,
            Json(json!({ "error": "group_proxy_failed", "detail": e.to_string() })),
        )),
    }
}

pub(crate) async fn ingest_event_local(
    state: &AppState,
    topic: &str,
    headers: &HeaderMap,
    body: Bytes,
    skip_hmac: bool,
    idempotency_override: Option<&str>,
) -> (StatusCode, Json<Value>) {
    let poc_span = crate::otel::ingest_event_span().unwrap_or_else(tracing::Span::none);
    async move {
        let signature = headers
            .get("X-Signature")
            .and_then(|v| v.to_str().ok())
            .unwrap_or_default()
            .to_string();
        let key = idempotency_key(headers).or_else(|| {
            idempotency_override
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .map(ToOwned::to_owned)
        });
        let headers_json = serializar_headers(headers);

        let secret = if skip_hmac {
            None
        } else {
            state.hmac_secret.as_deref().map(|s| s.as_str())
        };

        let result = service::ingest_event(
            &state.pool,
            &state.cache,
            secret,
            topic,
            &body,
            headers_json.as_deref(),
            key.as_deref(),
            &signature,
        )
        .await;

        match result {
            Ok(accepted) if accepted.duplicado => json_status(StatusCode::OK, &accepted),
            Ok(accepted) => {
                state.fila.acordar();
                json_status(StatusCode::ACCEPTED, &accepted)
            }
            Err(ErrorIngestao::InvalidSignature) => (
                StatusCode::UNAUTHORIZED,
                Json(json!({ "error": "signature invalid" })),
            ),
            Err(ErrorIngestao::TopicNotFound) => (
                StatusCode::NOT_FOUND,
                Json(json!({ "error": "topic_not_found" })),
            ),
            Err(ErrorIngestao::Internal(e)) => {
                error!("failure to ingest event: {}", e);
                error_internal(&e)
            }
        }
    }
    .instrument(poc_span)
    .await
}

async fn receber_event(
    State(state): State<AppState>,
    Path(topic): Path<String>,
    headers: HeaderMap,
    body: Bytes,
) -> impl IntoResponse {
    // Internal group wake forward: valid mesh token + X-Mesh-Group-Wake means the
    // leader already authenticated the caller; skip per-node HMAC and ensure the
    // owner is awake for the carried epoch before ingesting.
    let group_wake = headers
        .get("x-mesh-group-wake")
        .and_then(|v| v.to_str().ok())
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(ToOwned::to_owned);
    let group_epoch = headers
        .get("x-mesh-group-epoch")
        .and_then(|v| v.to_str().ok())
        .and_then(|s| s.trim().parse::<u64>().ok());
    let mesh_token_ok = state
        .mesh
        .token
        .as_ref()
        .map(|s| s.trim())
        .filter(|s| !s.is_empty())
        .map(|expected| {
            headers
                .get("x-mesh-token")
                .and_then(|v| v.to_str().ok())
                .unwrap_or("")
                == expected
        })
        .unwrap_or(false);
    let internal_group = group_wake.is_some() && mesh_token_ok;
    if internal_group {
        if let (Some(gate), Some(epoch)) = (&state.group_gate, group_epoch) {
            if let Err(e) = gate.ensure_awake(epoch) {
                return (
                    StatusCode::CONFLICT,
                    Json(json!({ "error": "stale_epoch", "detail": e.to_string() })),
                );
            }
        }
    }
    // Idle-member proxy (Task 3): a direct external call to an idle node is
    // forwarded to the leader instead of executing locally.
    if !internal_group {
        if let Some(resp) = maybe_proxy_to_leader(
            &state,
            &headers,
            axum::http::Method::POST,
            &format!("/events/{topic}"),
            &body,
        )
        .await
        {
            return resp;
        }
    }
    ingest_event_local(
        &state,
        &topic,
        &headers,
        body,
        internal_group,
        group_wake.as_deref(),
    )
    .await
}

#[derive(Debug, Deserialize)]
struct ParamsIngest {
    origem: Option<String>,
}

async fn ingest(
    State(state): State<AppState>,
    Query(params): Query<ParamsIngest>,
    headers: HeaderMap,
    uri: axum::http::Uri,
    body: Bytes,
) -> impl IntoResponse {
    let path_q = uri
        .path_and_query()
        .map(|pq| pq.as_str().to_string())
        .unwrap_or_else(|| "/ingest".to_string());
    if let Some(resp) =
        maybe_proxy_to_leader(&state, &headers, axum::http::Method::POST, &path_q, &body).await
    {
        return resp;
    }
    let traceparent = headers
        .get("traceparent")
        .and_then(|value| value.to_str().ok())
        .map(str::to_string);
    // Clone the Arc out of the lock: the guard must not be held across the await.
    let routes = state.routes.read().ok().and_then(|guard| guard.clone());
    let (status, payload) = match ingest::process(
        &state.pool,
        &state.cache,
        routes.as_deref(),
        params.origem.as_deref(),
        &body,
    )
    .await
    {
        Ok(response) => json_status(StatusCode::ACCEPTED, &response),
        Err(ErrorIngest::Disabled) => (
            StatusCode::NOT_FOUND,
            Json(json!({
                "error": "routing disabled: suba o hub with --config <file.json>"
            })),
        ),
        Err(ErrorIngest::JsonInvalido(e)) => (
            StatusCode::BAD_REQUEST,
            Json(json!({ "error": format!("body not and JSON valido: {e}") })),
        ),
        Err(ErrorIngest::SemProdutores) => (
            StatusCode::BAD_REQUEST,
            Json(json!({ "error": "table of routes without producers" })),
        ),
        Err(ErrorIngest::ProdutorDesconhecido(name)) => (
            StatusCode::BAD_REQUEST,
            Json(json!({ "error": format!("producer unknown: {name}") })),
        ),
        Err(ErrorIngest::ProdutorAmbiguo) => (
            StatusCode::BAD_REQUEST,
            Json(json!({
                "error": "table with varios producers: informe ?origem=<name>"
            })),
        ),
        Err(ErrorIngest::SemTopicoPadrao) => (
            StatusCode::BAD_REQUEST,
            Json(json!({ "error": "nada casou and default_topic empty in config" })),
        ),
        Err(ErrorIngest::TopicNotFound(topic)) => (
            StatusCode::NOT_FOUND,
            Json(json!({ "error": format!("topic not_found: {topic}") })),
        ),
        Err(ErrorIngest::Internal(e)) => {
            error!("failure in /ingest: {}", e);
            error_internal(&e)
        }
    };
    // Best-effort/fail-open: o span da leg app->hub nunca altera a resposta.
    hub_trace::record(
        SpanStore::new(state.pool.clone()),
        traceparent.as_deref(),
        "POST",
        "/ingest",
        status.as_u16(),
    );
    (status, payload)
}

/// Reads the idempotency key from the request headers, preferring the English
/// spelling (`X-Idempotency`) and falling back to the legacy Portuguese alias
/// (`X-Idempotencia`). Values are trimmed; empty or missing candidates yield `None`.
fn idempotency_key(headers: &HeaderMap) -> Option<String> {
    ["X-Idempotency", "X-Idempotencia"].iter().find_map(|name| {
        headers
            .get(*name)
            .and_then(|v| v.to_str().ok())
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(|s| s.to_string())
    })
}

fn serializar_headers(headers: &HeaderMap) -> Option<String> {
    if headers.is_empty() {
        return None;
    }
    let mut mapa = Map::new();
    for (name, value) in headers.iter() {
        if let Ok(text) = value.to_str() {
            mapa.insert(name.as_str().to_string(), json!(text));
        }
    }
    serde_json::to_string(&mapa).ok()
}

#[derive(Debug, Deserialize)]
struct FiltroEntregas {
    status: Option<String>,
    topic: Option<String>,
    limite: Option<i64>,
}

async fn list_deliveries(
    State(state): State<AppState>,
    Query(filtro): Query<FiltroEntregas>,
) -> impl IntoResponse {
    let limite = filtro.limite.unwrap_or(50).clamp(1, 1000);
    match db::list_deliveries(
        &state.pool,
        filtro.status.as_deref(),
        filtro.topic.as_deref(),
        limite,
    )
    .await
    {
        Ok(deliveries) => json_status(StatusCode::OK, &deliveries),
        Err(e) => error_internal(&e),
    }
}

#[derive(Debug, Deserialize)]
struct FiltroProxied {
    source: Option<String>,
    destination: Option<String>,
    limite: Option<i64>,
}

/// E4 — a visao "de onde veio e para onde vai": as transacoes interceptadas, mais recentes
/// primeiro, com filtro por origem e destino. So' metadados.
async fn list_proxied(
    State(state): State<AppState>,
    Query(filtro): Query<FiltroProxied>,
) -> impl IntoResponse {
    let limite = filtro.limite.unwrap_or(100).clamp(1, 1000);
    match db::list_proxied(
        &state.pool,
        filtro.source.as_deref(),
        filtro.destination.as_deref(),
        limite,
    )
    .await
    {
        Ok(itens) => json_status(StatusCode::OK, &itens),
        Err(e) => error_internal(&e),
    }
}

#[derive(Debug, Deserialize)]
struct FiltroFlow {
    per_topic: Option<i64>,
    topic: Option<String>,
}

/// Visao de sequencia do dashboard: os events mais recentes (os `per_topic` ultimos de cada
/// topico) com as entregas de cada um, do mais antigo para o mais novo.
///
/// A janela e' por topico de proposito: um `LIMIT` global num hub com sampler devolve so' os ticks
/// do mesmo topico e esconde o resto da topologia. `per_topic` e' limitado a 20 para a tela nao
/// receber uma consulta sem teto.
async fn get_flow(
    State(state): State<AppState>,
    Query(filtro): Query<FiltroFlow>,
) -> impl IntoResponse {
    let per_topic = filtro.per_topic.unwrap_or(3).clamp(1, 20);
    match db::list_flow(&state.pool, per_topic, filtro.topic.as_deref()).await {
        Ok(events) => {
            let total = events.len();
            json_status(
                StatusCode::OK,
                &json!({ "per_topic": per_topic, "events_total": total, "events": events }),
            )
        }
        Err(e) => error_internal(&e),
    }
}

/// E13 etapa 4 — a consulta do trace.
///
/// `GET /trace?tvdb=371310` ou `GET /trace?torrent=<hash>`. O parametro e' o TIPO da ancora
/// (`tvdb`, `tmdb`, `imdb`, `torrent`, `path`), e o valor vem junto — assim nao ha' ambiguidade
/// entre "o numero 1 como tvdbId" e "o numero 1 como id interno", que a medicao do E12 mostrou
/// serem coisas diferentes.
#[derive(Debug, Deserialize)]
struct FiltroTrace {
    tvdb: Option<String>,
    tmdb: Option<String>,
    imdb: Option<String>,
    torrent: Option<String>,
    path: Option<String>,
}

async fn get_trace(
    State(state): State<AppState>,
    Query(f): Query<FiltroTrace>,
) -> impl IntoResponse {
    let poc_span = crate::otel::get_trace_span().unwrap_or_else(tracing::Span::none);
    async move {
        // Exatamente UMA ancora por consulta: aceitar varias misturaria traces de titulos
        // diferentes numa resposta so', e o usuario nao saberia qual linha veio de qual.
        let escolhida = [
            ("tvdb", f.tvdb),
            ("tmdb", f.tmdb),
            ("imdb", f.imdb),
            ("torrent", f.torrent),
            ("path", f.path),
        ]
        .into_iter()
        .filter_map(|(k, v)| v.map(|v| (k, v)))
        .collect::<Vec<_>>();

        match escolhida.len() {
            1 => {
                let (kind, valor) = &escolhida[0];
                match trace::trace(&state.pool, kind, valor).await {
                    Ok(t) => json_status(StatusCode::OK, &t),
                    Err(e) => error_internal(&e),
                }
            }
            0 => json_status(
                StatusCode::BAD_REQUEST,
                &json!({
                    "error": "informe uma ancora: ?tvdb=, ?tmdb=, ?imdb=, ?torrent= ou ?path=",
                    "exemplo": "/trace?tvdb=371310",
                }),
            ),
            _ => json_status(
                StatusCode::BAD_REQUEST,
                &json!({"error": "informe apenas UMA ancora por consulta"}),
            ),
        }
    }
    .instrument(poc_span)
    .await
}

/// Decodifica `%XX` na query crua, sem dependência extra.
fn percent_decode(value: &str) -> String {
    let bytes = value.as_bytes();
    let mut out = Vec::with_capacity(bytes.len());
    let mut index = 0;
    while index < bytes.len() {
        if bytes[index] == b'%' && index + 2 < bytes.len() {
            let hex = |byte: u8| match byte {
                b'0'..=b'9' => Some(byte - b'0'),
                b'a'..=b'f' => Some(byte - b'a' + 10),
                b'A'..=b'F' => Some(byte - b'A' + 10),
                _ => None,
            };
            if let (Some(high), Some(low)) = (hex(bytes[index + 1]), hex(bytes[index + 2])) {
                out.push(high << 4 | low);
                index += 3;
                continue;
            }
        }
        out.push(bytes[index]);
        index += 1;
    }
    String::from_utf8_lossy(&out).into_owned()
}

/// Parse manual da query cru: axum não pode rejeitar `?limit=abc` antes da autenticação.
fn parse_spans_limit(raw: Option<&str>) -> Result<usize, ()> {
    let Some(raw) = raw else {
        return Ok(1000);
    };
    for pair in raw.split('&') {
        let mut parts = pair.splitn(2, '=');
        if percent_decode(parts.next().unwrap_or("")) == "limit" {
            let value = percent_decode(parts.next().unwrap_or(""));
            return value.parse::<usize>().map_err(|_| ());
        }
    }
    Ok(1000)
}

/// `GET /trace/<trace_id>/spans` — detalhe técnico da request (waterfall).
/// Autenticação única por `x-mesh-token`; `trace_id` inválido nunca é ecoado.
fn span_json(row: &SpanRow) -> Value {
    let attributes = match serde_json::from_str::<Value>(&row.attributes_json) {
        Ok(Value::Object(map)) => {
            // Mesmo teto da ingestão: 32 chaves e 4 KiB por valor na leitura.
            let mut capped = Map::new();
            for (key, value) in map {
                if capped.len() >= MAX_ATTRIBUTES {
                    break;
                }
                if value.to_string().len() > MAX_ATTRIBUTE_VALUE_BYTES {
                    continue;
                }
                capped.insert(key, value);
            }
            Value::Object(capped)
        }
        Ok(_) => {
            warn!("attributes_json de span não é objeto");
            Value::Null
        }
        Err(_) => {
            warn!("attributes_json de span inválido");
            Value::Null
        }
    };
    json!({
        "span_id": row.span_id,
        "parent_span_id": row.parent_span_id,
        "name": row.name,
        "start_ns": row.start_ns,
        "duration_ns": row.duration_ns,
        "status": row.status,
        "attributes": attributes,
        "service": row.service,
        "created_at": row.created_at,
    })
}

async fn get_trace_spans(
    State(state): State<AppState>,
    Path(trace_id): Path<String>,
    RawQuery(raw): RawQuery,
    headers: HeaderMap,
) -> (StatusCode, Json<Value>) {
    if let Some(err) = require_mesh_token(&state, &headers) {
        return err;
    }
    let label = "Spans da request";
    // Validar antes do estado desligado: id inválido é 400 mesmo sem opt-in.
    if !is_valid_trace_id(&trace_id) {
        return json_status(
            StatusCode::BAD_REQUEST,
            &json!({"error":"invalid_trace_id"}),
        );
    }
    if !otel::enabled() {
        return json_status(
            StatusCode::OK,
            &json!({
                "trace_id": trace_id,
                "label": label,
                "otel_enabled": false,
                "spans": [],
                "truncated": false,
            }),
        );
    }

    let limit = match parse_spans_limit(raw.as_deref()) {
        Ok(limit) => limit.clamp(1, 1000),
        Err(_) => {
            return json_status(StatusCode::BAD_REQUEST, &json!({"error":"invalid_limit"}));
        }
    };
    let store = SpanStore::new(state.pool.clone());
    match store.by_trace_id_limited(&trace_id, limit).await {
        Ok(rows) => {
            let spans: Vec<Value> = rows.into_iter().map(|row| span_json(&row)).collect();
            // Contrato da spec: `truncated` é true quando o retorno iguala `limit`.
            let truncated = spans.len() == limit;
            json_status(
                StatusCode::OK,
                &json!({
                    "trace_id": trace_id,
                    "label": label,
                    "otel_enabled": true,
                    "spans": spans,
                    "truncated": truncated,
                }),
            )
        }
        Err(_) => {
            error!("falha ao ler spans do trace");
            json_status(
                StatusCode::INTERNAL_SERVER_ERROR,
                &json!({"error":"spanstore_unavailable"}),
            )
        }
    }
}

/// `GET /trace/<trace_id>/wide` — projeção derivada na leitura, um objeto por trace.
async fn get_trace_wide(
    State(state): State<AppState>,
    Path(trace_id): Path<String>,
    headers: HeaderMap,
) -> (StatusCode, Json<Value>) {
    if let Some(err) = require_mesh_token(&state, &headers) {
        return err;
    }
    if !is_valid_trace_id(&trace_id) {
        return json_status(
            StatusCode::BAD_REQUEST,
            &json!({"error":"invalid_trace_id"}),
        );
    }
    if !otel::enabled() {
        let empty = WideEvent {
            trace_id: trace_id.clone(),
            started_at: String::new(),
            duration_ms: 0.0,
            status: "ok".to_string(),
            error: None,
            span_count: 0,
            phases_ms: Map::new(),
            attributes: Map::new(),
            spans: format!("/trace/{trace_id}/spans"),
        };
        return json_status(StatusCode::OK, &empty);
    }

    let store = SpanStore::new(state.pool.clone());
    match store.wide(&trace_id).await {
        Ok(wide) => json_status(StatusCode::OK, &wide),
        Err(_) => {
            error!("falha ao derivar wide event");
            json_status(
                StatusCode::INTERNAL_SERVER_ERROR,
                &json!({"error":"spanstore_unavailable"}),
            )
        }
    }
}

/// Teto de varredura da flame agregada: spans lidos do banco por request.
const FLAME_SCAN_CAP: usize = 5000;
/// Teto de traces recentes no modo `?limit=` da flame agregada.
const FLAME_TRACE_CAP: usize = 100;

#[derive(Debug, Deserialize)]
struct FlameQuery {
    window: Option<String>,
    limit: Option<usize>,
}

/// Janela textual (`30s`, `15m`, `1h`, `7d`) em segundos; teto de 30 dias.
fn parse_window_secs(value: &str) -> Option<i64> {
    let value = value.trim();
    let (digits, multiplier) = match value.chars().last()? {
        's' => (&value[..value.len() - 1], 1_i64),
        'm' => (&value[..value.len() - 1], 60),
        'h' => (&value[..value.len() - 1], 60 * 60),
        'd' => (&value[..value.len() - 1], 60 * 60 * 24),
        _ => return None,
    };
    if digits.is_empty() || !digits.chars().all(|c| c.is_ascii_digit()) {
        return None;
    }
    let n: i64 = digits.parse().ok()?;
    let secs = n.checked_mul(multiplier)?;
    (1..=30 * 60 * 60 * 24).contains(&secs).then_some(secs)
}

/// `GET /trace/flame` — árvore agregada (service → name → rota) sobre o
/// spanstore, pronta para a flame do front: `?window=1h` (padrão) ou
/// `?limit=N` traces recentes. Janela vazia devolve a raiz `all` com valor 0.
/// Mesma auth dos demais endpoints de trace; nenhum token vai para log.
async fn get_trace_flame(
    State(state): State<AppState>,
    Query(query): Query<FlameQuery>,
    headers: HeaderMap,
) -> (StatusCode, Json<Value>) {
    if let Some(err) = require_mesh_token(&state, &headers) {
        return err;
    }
    let store = SpanStore::new(state.pool.clone());
    let rows = if let Some(limit) = query.limit {
        let traces = limit.clamp(1, FLAME_TRACE_CAP);
        store.flame_rows_recent_traces(traces, FLAME_SCAN_CAP).await
    } else {
        let secs = match query.window.as_deref() {
            Some(window) => match parse_window_secs(window) {
                Some(secs) => secs,
                None => {
                    return json_status(
                        StatusCode::BAD_REQUEST,
                        &json!({"error":"invalid_window"}),
                    )
                }
            },
            None => 60 * 60,
        };
        let since = db::formatar(Utc::now() - chrono::Duration::seconds(secs));
        store.flame_rows_since(&since, FLAME_SCAN_CAP).await
    };
    match rows {
        Ok(rows) => json_status(
            StatusCode::OK,
            &serde_json::to_value(crate::spanstore::aggregate_flame(&rows))
                .unwrap_or(Value::Null),
        ),
        Err(_) => {
            error!("falha ao agregar spans da flame");
            json_status(
                StatusCode::INTERNAL_SERVER_ERROR,
                &json!({"error":"spanstore_unavailable"}),
            )
        }
    }
}

const INGEST_MAX_BODY_BYTES: usize = 512 * 1024;
const INGEST_MAX_SPANS: usize = 256;
const INGEST_MAX_NAME_BYTES: usize = 256;
const INGEST_MAX_SERVICE_BYTES: usize = 128;
const INGEST_MAX_ATTRIBUTE_KEY_BYTES: usize = 128;

#[derive(Debug, Deserialize)]
struct IngestSpanPayload {
    trace_id: String,
    span_id: String,
    parent_id: Option<String>,
    name: String,
    start_ns: Value,
    duration_ns: Value,
    status: String,
    #[serde(default)]
    attributes: Map<String, Value>,
    service: String,
}

#[derive(Debug, Deserialize)]
struct IngestBatchPayload {
    spans: Vec<IngestSpanPayload>,
}

fn invalid_span(index: usize, field: &str) -> (StatusCode, Json<Value>) {
    json_status(
        StatusCode::BAD_REQUEST,
        &json!({"error":"invalid_span","index":index,"field":field}),
    )
}

/// `u64` do payload → `i64` do banco por conversão checked; nunca ecoa o valor.
fn ingest_i64(value: &Value) -> Option<i64> {
    value.as_u64().and_then(|number| i64::try_from(number).ok())
}

/// `POST /trace/spans/ingest` — caminho canônico do span `nervature.executor.task`.
/// O executor é o dono único desse span (`docker/hub-executor-ingest.py`); o hub
/// apenas propaga o `TRACEPARENT` no `docker run` e não cria nem insere o filho.
/// Ruling: fila/retry/drop internos do produtor genérico são **não aplicáveis**
/// nesta frente (o entrypoint stdlib já drena retries antes de devolver o exit
/// code); não é pendência.
async fn post_trace_spans_ingest(
    State(state): State<AppState>,
    headers: HeaderMap,
    body: Bytes,
) -> (StatusCode, Json<Value>) {
    if let Some(err) = require_mesh_token(&state, &headers) {
        return err;
    }
    if !otel::enabled() {
        return json_status(StatusCode::OK, &json!({"enabled":false,"accepted":0}));
    }
    // O limite de 512 KiB é aplicado pelo `DefaultBodyLimit` da rota, antes do
    // buffering; não há checagem pós-fato (o body nunca passa do limite).
    let batch: IngestBatchPayload = match serde_json::from_slice(&body) {
        Ok(batch) => batch,
        Err(_) => return json_status(StatusCode::BAD_REQUEST, &json!({"error":"invalid_json"})),
    };
    if batch.spans.len() > INGEST_MAX_SPANS {
        return json_status(
            StatusCode::PAYLOAD_TOO_LARGE,
            &json!({"error":"too_many_spans"}),
        );
    }

    // Validação completa antes de tocar no DB: lote inválido não grava parcialmente.
    let mut rows = Vec::with_capacity(batch.spans.len());
    for (index, span) in batch.spans.iter().enumerate() {
        if !is_valid_trace_id(&span.trace_id) {
            return invalid_span(index, "trace_id");
        }
        if !is_valid_span_id(&span.span_id) {
            return invalid_span(index, "span_id");
        }
        if span
            .parent_id
            .as_deref()
            .is_some_and(|id| !is_valid_span_id(id))
        {
            return invalid_span(index, "parent_id");
        }
        if span.name.is_empty() || span.name.len() > INGEST_MAX_NAME_BYTES {
            return invalid_span(index, "name");
        }
        if span.service.is_empty() || span.service.len() > INGEST_MAX_SERVICE_BYTES {
            return invalid_span(index, "service");
        }
        if !matches!(span.status.as_str(), "ok" | "error" | "unset") {
            return invalid_span(index, "status");
        }
        let start_ns = match ingest_i64(&span.start_ns) {
            Some(value) => value,
            None => return invalid_span(index, "start_ns"),
        };
        let duration_ns = match ingest_i64(&span.duration_ns) {
            Some(value) => value,
            None => return invalid_span(index, "duration_ns"),
        };
        if span.attributes.len() > MAX_ATTRIBUTES {
            return invalid_span(index, "attributes");
        }
        if span.attributes.iter().any(|(key, value)| {
            key.len() > INGEST_MAX_ATTRIBUTE_KEY_BYTES
                || value.to_string().len() > MAX_ATTRIBUTE_VALUE_BYTES
        }) {
            return invalid_span(index, "attributes");
        }

        rows.push(SpanRow {
            trace_id: span.trace_id.clone(),
            span_id: span.span_id.clone(),
            parent_span_id: span.parent_id.clone(),
            name: span.name.clone(),
            start_ns,
            duration_ns,
            status: span.status.clone(),
            attributes_json: Value::Object(span.attributes.clone()).to_string(),
            service: span.service.clone(),
            created_at: db::now(),
        });
    }

    // Ruling aceito: payload `{"spans":[]}` é válido e responde 202 com `accepted:0`.
    let accepted = rows.len();
    match SpanStore::new(state.pool.clone()).insert_batch(rows).await {
        Ok(()) => json_status(StatusCode::ACCEPTED, &json!({"accepted":accepted})),
        Err(_) => {
            error!("falha ao inserir spans ingeridos");
            json_status(
                StatusCode::INTERNAL_SERVER_ERROR,
                &json!({"error":"ingest_unavailable"}),
            )
        }
    }
}

/// E14 — reprocessa em LOTE as deliveries com falha permanente.
///
/// `POST /deliveries/retry-falhas` — sem corpo, devolve QUANTAS seriam reprocessadas (nao
/// reprocessa nada). E' o "dry-run", para o operador ver o tamanho antes de agir.
///
/// `POST /deliveries/retry-falhas?confirmar=1` — reprocessa de fato. Exige a confirmacao
/// explicita porque a operacao mexe em muitas linhas de uma vez: um `curl` distraido no
/// endpoint errado nao pode recolocar centenas de entregas falhas na fila.
///
/// Filtros opcionais: `?subscriber=nome` e `?topic=nome`. `?limite=N` (padrao 100, max 1000).
///
/// Por que existe: a falha de configuracao do e2e (chave ausente) deixou 37 `permanent_failure`
/// que continuam listados e fazem o trace parecer quebrado. O retry por id funciona, mas 37
/// chamadas manuais nao e' caminho operacional.
#[derive(Debug, Deserialize)]
struct FiltroRetryFalhas {
    subscriber: Option<String>,
    topic: Option<String>,
    limite: Option<i64>,
    confirmar: Option<String>,
}

async fn post_retry_falhas(
    State(state): State<AppState>,
    Query(f): Query<FiltroRetryFalhas>,
) -> impl IntoResponse {
    let limite = f.limite.unwrap_or(100).clamp(1, 1000);
    let sub = f.subscriber.as_deref();
    let top = f.topic.as_deref();

    // Sempre conta primeiro: o numero e' a informacao principal da resposta, tanto no dry-run
    // quanto na execucao (o operador precisa saber o tamanho do que mexeu).
    let quantas = match db::contar_falhas(&state.pool, sub, top).await {
        Ok(n) => n,
        Err(e) => return error_internal(&e),
    };

    let confirmado = f.confirmar.as_deref() == Some("1") || f.confirmar.as_deref() == Some("true");
    if !confirmado {
        return json_status(
            StatusCode::OK,
            &json!({
                "modo": "dry-run",
                "falhas_no_escopo": quantas,
                "seriam_reprocessadas": quantas.min(limite),
                "limite": limite,
                "filtros": { "subscriber": sub, "topic": top },
                "para_executar": format!(
                    "/deliveries/retry-falhas?confirmar=1&limite={limite}{}{}",
                    sub.map(|s| format!("&subscriber={s}")).unwrap_or_default(),
                    top.map(|t| format!("&topic={t}")).unwrap_or_default(),
                ),
            }),
        );
    }

    match db::retry_falhas(&state.pool, sub, top, limite).await {
        Ok(n) => json_status(
            StatusCode::ACCEPTED,
            &json!({
                "modo": "executado",
                "recolocadas_na_fila": n,
                "falhas_no_escopo_antes": quantas,
                "restantes": (quantas - n).max(0),
                "filtros": { "subscriber": sub, "topic": top },
            }),
        ),
        Err(e) => error_internal(&e),
    }
}

async fn retry_delivery(State(state): State<AppState>, Path(id): Path<i64>) -> impl IntoResponse {
    match db::retry_delivery(&state.pool, id).await {
        Ok(true) => (
            StatusCode::ACCEPTED,
            Json(json!({ "id": id, "status": "pending" })),
        ),
        Ok(false) => (
            StatusCode::NOT_FOUND,
            Json(json!({ "error": "delivery not_found" })),
        ),
        Err(e) => error_internal(&e),
    }
}

#[cfg(test)]
mod tests {
    use super::{
        cauda, comando_valido, idempotency_key, resultado_do_stdout, validar_run, RunRequest,
    };
    use axum::http::{HeaderMap, HeaderValue};
    use serde_json::{json, Value};

    fn headers(pairs: &[(&'static str, &str)]) -> HeaderMap {
        let mut map = HeaderMap::new();
        for (name, value) in pairs {
            map.insert(*name, HeaderValue::from_str(value).expect("header value"));
        }
        map
    }

    #[test]
    fn reads_english_header() {
        let map = headers(&[("X-Idempotency", "abc")]);
        assert_eq!(idempotency_key(&map), Some("abc".to_string()));
    }

    #[test]
    fn reads_legacy_portuguese_header() {
        let map = headers(&[("X-Idempotencia", "abc")]);
        assert_eq!(idempotency_key(&map), Some("abc".to_string()));
    }

    #[test]
    fn english_header_wins_over_legacy() {
        let map = headers(&[("X-Idempotency", "english"), ("X-Idempotencia", "legacy")]);
        assert_eq!(idempotency_key(&map), Some("english".to_string()));
    }

    #[test]
    fn missing_or_empty_header_is_none() {
        assert_eq!(idempotency_key(&HeaderMap::new()), None);
        let vazio = headers(&[("X-Idempotency", "")]);
        assert_eq!(idempotency_key(&vazio), None);
        let espacos = headers(&[("X-Idempotency", "   ")]);
        assert_eq!(idempotency_key(&espacos), None);
    }

    #[test]
    fn value_is_trimmed() {
        let map = headers(&[("X-Idempotency", "  abc  ")]);
        assert_eq!(idempotency_key(&map), Some("abc".to_string()));
    }

    // ---------------------------------------------------------------------------------------
    // POST /run — validação, parsing do result e clamp do timeout.
    // ---------------------------------------------------------------------------------------

    fn req(command: Value, event: Value, timeout: Value) -> RunRequest {
        RunRequest {
            command: (command != Value::Null).then_some(command),
            event: (event != Value::Null).then_some(event),
            timeout_ms: (timeout != Value::Null).then_some(timeout),
        }
    }

    fn validar(command: Value, event: Value, timeout: Value) -> Result<super::RunValidado, String> {
        validar_run(req(command, event, timeout), 20_000, 60_000)
    }

    #[test]
    fn run_command_pattern_accepts_the_contract_examples() {
        for name in ["echo", "echo.py", "a", "torrent-health", "a0._-"] {
            assert!(comando_valido(name), "{name} deveria ser válido");
        }
        assert!(comando_valido(&"a".repeat(64)));
    }

    #[test]
    fn run_command_pattern_rejects_everything_else() {
        for name in [
            "",
            "-echo",
            ".echo",
            "Echo",
            "echo py",
            "echo/py",
            "echo\npy",
            &"a".repeat(65),
        ] {
            assert!(!comando_valido(name), "{name:?} deveria ser inválido");
        }
    }

    #[test]
    fn run_400_when_command_is_missing_empty_or_not_a_string() {
        assert!(validar(Value::Null, json!({"a": 1}), Value::Null).is_err());
        assert!(validar(json!(""), json!({"a": 1}), Value::Null).is_err());
        assert!(validar(json!(42), json!({"a": 1}), Value::Null).is_err());
        assert!(validar(json!("Echo"), json!({"a": 1}), Value::Null).is_err());
    }

    #[test]
    fn run_400_when_event_is_absent_or_not_an_object() {
        assert!(validar(json!("echo"), Value::Null, Value::Null).is_err());
        assert!(validar(json!("echo"), json!([1, 2]), Value::Null).is_err());
        assert!(validar(json!("echo"), json!("texto"), Value::Null).is_err());
        assert!(validar(json!("echo"), json!(null), Value::Null).is_err());
    }

    #[test]
    fn run_400_when_timeout_is_not_a_positive_integer() {
        for timeout in [json!(0), json!(-1), json!(1.5), json!("1000"), json!(true)] {
            assert!(
                validar(json!("echo"), json!({"a": 1}), timeout.clone()).is_err(),
                "{timeout} deveria ser recusado"
            );
        }
    }

    #[test]
    fn run_default_timeout_is_the_smaller_of_executor_and_run_cap() {
        let padrao = validar(json!("echo"), json!({"a": 1}), Value::Null).expect("válido");
        assert_eq!(padrao.timeout.as_millis(), 20_000);

        let cap_menor = validar_run(
            req(json!("echo"), json!({"a": 1}), Value::Null),
            90_000,
            25_000,
        )
        .expect("válido");
        assert_eq!(cap_menor.timeout.as_millis(), 25_000);
    }

    #[test]
    fn run_requested_timeout_is_clamped_not_rejected() {
        let pedido = validar(json!("echo"), json!({"a": 1}), json!(120_000)).expect("válido");
        assert_eq!(pedido.timeout.as_millis(), 60_000);

        let menor = validar(json!("echo"), json!({"a": 1}), json!(750)).expect("válido");
        assert_eq!(menor.timeout.as_millis(), 750);
    }

    #[test]
    fn run_result_parses_object_and_array_only() {
        assert_eq!(
            resultado_do_stdout(r#"{"verdict":"no_peers"}"#),
            json!({"verdict": "no_peers"})
        );
        assert_eq!(resultado_do_stdout("[1,2]"), json!([1, 2]));
        assert_eq!(resultado_do_stdout("\"texto\""), Value::Null);
        assert_eq!(resultado_do_stdout("42"), Value::Null);
        assert_eq!(resultado_do_stdout("not json"), Value::Null);
        assert_eq!(resultado_do_stdout(""), Value::Null);
    }

    #[test]
    fn run_stderr_is_the_tail() {
        assert_eq!(cauda("abc", 2000), "abc");
        assert_eq!(cauda("abcdef", 3), "def");
        assert_eq!(cauda("ação", 2), "ão");
    }
}

async fn list_ephemeral_services(State(state): State<AppState>) -> impl IntoResponse {
    let Some(mgr) = state.ephemeral.as_ref() else {
        return (
            StatusCode::NOT_FOUND,
            Json(serde_json::json!({"error":"ephemeral services not enabled"})),
        )
            .into_response();
    };
    Json(serde_json::json!({"services": mgr.list_status().await})).into_response()
}

async fn wake_ephemeral_service(
    State(state): State<AppState>,
    axum::extract::Path(name): axum::extract::Path<String>,
) -> impl IntoResponse {
    let Some(mgr) = state.ephemeral.as_ref() else {
        return (
            StatusCode::NOT_FOUND,
            Json(serde_json::json!({"error":"ephemeral services not enabled"})),
        )
            .into_response();
    };
    let _ = mgr.touch_name(&name).await;
    match mgr.ensure_running(&name).await {
        Ok(()) => {
            Json(serde_json::json!({"ok":true,"name":name,"state":"running"})).into_response()
        }
        Err(e) => (
            StatusCode::BAD_GATEWAY,
            Json(serde_json::json!({"error":e.to_string()})),
        )
            .into_response(),
    }
}

async fn sleep_ephemeral_service(
    State(state): State<AppState>,
    axum::extract::Path(name): axum::extract::Path<String>,
) -> impl IntoResponse {
    let Some(mgr) = state.ephemeral.as_ref() else {
        return (
            StatusCode::NOT_FOUND,
            Json(serde_json::json!({"error":"ephemeral services not enabled"})),
        )
            .into_response();
    };
    match mgr.sleep(&name).await {
        Ok(()) => Json(serde_json::json!({"ok":true,"name":name,"state":"idle"})).into_response(),
        Err(e) => (
            StatusCode::BAD_GATEWAY,
            Json(serde_json::json!({"error":e.to_string()})),
        )
            .into_response(),
    }
}
