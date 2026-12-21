//! T2 — span proprio do hub na leg `POST /ingest` (opcao ii do complete-tracing).
//!
//! Com `traceparent` W3C valido o hub grava um `hub.ingest` (service
//! `nervature-hub`, original_dst `172.23.0.2:8095`); sem header ou header invalido
//! nada e' gravado e a resposta do ingest nao muda (202).

use axum::body::Body;
use axum::http::{Request, StatusCode};
use serde_json::{json, Value};
use sqlx::SqlitePool;
use std::sync::Arc;
use std::time::Duration;
use tower::ServiceExt;

use nervature::api::{router, AppState};
use nervature::cache::SubscriberCache;
use nervature::db;
use nervature::otel::{self, OtelGuard};
use nervature::routes::EventsConfig;
use nervature::spanstore::SpanStore;

const ROTAS: &str = r#"{
  "producers": {
    "sonarr": {
      "selector": "/eventType",
      "routes": {"Download": ["media.imported"]},
      "fields": {"event": "/eventType", "title": "/series/title"}
    }
  },
  "default_topic": "not.classified"
}"#;

const PAYLOAD: &str = r#"{
  "eventType": "Download",
  "series": {"id": 42, "title": "Test Hub"}
}"#;

/// Liga o otel uma vez por processo de teste: o estado é global e `configure(true)`
/// instala subscriber/propagator; os spans de `hub_trace` são inseridos direto no
/// pool do teste, então o writer só precisa existir enquanto o gate está aberto.
fn enable_otel() {
    use std::sync::OnceLock;
    static GUARD: OnceLock<OtelGuard> = OnceLock::new();
    let path = std::env::temp_dir().join(format!(
        "nervature-hub-ingest-span-test-{}.db",
        std::process::id()
    ));
    std::env::set_var("NERVATURE_SPAN_DB", &path);
    GUARD.get_or_init(|| {
        otel::configure(true, None, 1.0)
            .expect("configure true")
            .expect("guard do otel")
    });
}

const TRACE: &str = "4bf92f3577b34da6a3ce929d0e0e4736";
const PARENT: &str = "00f067aa0ba902b7";
const TRACEPARENT: &str = "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01";

fn state(pool: SqlitePool) -> AppState {
    let (recarga, _rx) = tokio::sync::watch::channel(0u64);
    AppState {
        logs: Default::default(),
        pool,
        cache: Arc::new(SubscriberCache::new()),
        recarga,
        hmac_secret: None,
        routes: Arc::new(std::sync::RwLock::new(Some(Arc::new(
            serde_json::from_str::<EventsConfig>(ROTAS).expect("routes"),
        )))),
        fila: nervature::fila::FilaAviso::nova(),
        http: nervature::dashboard::probe_client().expect("cliente de probe"),
        started: chrono::Utc::now(),
        stream: nervature::stream::StreamHub::new(),
        executor: None,
        mesh: nervature::mesh::MeshConfig::default(),
        group_gate: None,
        ephemeral: None,
        mdns: Arc::new(std::sync::RwLock::new(None)),
        mdns_config: Arc::new(std::sync::RwLock::new(Default::default())),
        legacy_mdns: Arc::new(std::sync::RwLock::new(None)),
        pipeline_worker: None,
        pipeline_events: std::sync::Arc::new(nervature::pipeline_events::PipelineEventHub::default()),
        nginx: None,
        config_path: std::path::PathBuf::new(),
        executor_scripts: std::path::PathBuf::new(),
        reload_lock: Arc::new(tokio::sync::Mutex::new(())),
    }
}

async fn post_ingest(app: &axum::Router, traceparent: Option<&str>) -> (StatusCode, Value) {
    let mut builder = Request::builder()
        .method("POST")
        .uri("/ingest")
        .header("content-type", "application/json");
    if let Some(value) = traceparent {
        builder = builder.header("traceparent", value);
    }
    let response = app
        .clone()
        .oneshot(builder.body(Body::from(PAYLOAD)).expect("request"))
        .await
        .expect("response");
    let status = response.status();
    let bytes = axum::body::to_bytes(response.into_body(), 1024 * 1024)
        .await
        .expect("body");
    (
        status,
        serde_json::from_slice(&bytes).unwrap_or(Value::Null),
    )
}

async fn count_spans(pool: &SqlitePool) -> i64 {
    let existe: i64 = sqlx::query_scalar::<_, i64>(
        "SELECT COUNT(*) FROM sqlite_master WHERE type='table' AND name='spans'",
    )
    .fetch_one(pool)
    .await
    .expect("sqlite_master");
    if existe == 0 {
        return 0;
    }
    sqlx::query_scalar::<_, i64>("SELECT COUNT(*) FROM spans")
        .fetch_one(pool)
        .await
        .expect("count spans")
}

async fn wait_hub_span(store: &SpanStore) -> Vec<nervature::spanstore::SpanRow> {
    for _ in 0..100 {
        let rows = store.by_trace_id(TRACE).await.expect("by trace");
        if !rows.is_empty() {
            return rows;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    Vec::new()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn ingest_com_traceparent_grava_span_do_hub_e_resposta_nao_muda() {
    enable_otel();
    let dir = tempfile::tempdir().expect("tmpdir");
    let pool = db::init(dir.path().join("hub_ingest.db").to_str().unwrap())
        .await
        .expect("pool");
    db::create_topic(&pool, "media.imported", None)
        .await
        .expect("topic");
    db::create_topic(&pool, "not.classified", None)
        .await
        .expect("topic default");
    let app = router(state(pool.clone()));

    // ANTES: um ingest sem traceparent responde 202 e nao grava span.
    let before = count_spans(&pool).await;
    let (status, body) = post_ingest(&app, None).await;
    assert_eq!(status, StatusCode::ACCEPTED);
    assert!(body.is_object(), "resposta do ingest inesperada: {body}");
    assert_eq!(count_spans(&pool).await, before, "sem header gravou span");

    // Header invalido: mesma resposta e nenhum span.
    let (status, _) = post_ingest(&app, Some("not-a-traceparent")).await;
    assert_eq!(status, StatusCode::ACCEPTED);
    assert_eq!(
        count_spans(&pool).await,
        before,
        "header invalido gravou span"
    );

    // DURANTE/DEPOIS: header valido grava o span do hub com a leg .2:8095.
    let (status, body) = post_ingest(&app, Some(TRACEPARENT)).await;
    assert_eq!(status, StatusCode::ACCEPTED);
    assert!(body.is_object(), "resposta do ingest mudou: {body}");
    let rows = wait_hub_span(&SpanStore::new(pool.clone())).await;
    assert_eq!(rows.len(), 1, "esperado 1 span do hub, veio {}", rows.len());
    let row = &rows[0];
    assert_eq!(row.service, "nervature-hub");
    assert_eq!(row.name, "hub.ingest");
    assert_eq!(row.parent_span_id.as_deref(), Some(PARENT));
    assert_eq!(row.trace_id, TRACE);
    let attrs: Value = serde_json::from_str(&row.attributes_json).expect("attrs");
    assert_eq!(attrs["original_dst"], "172.23.0.2:8095");
    assert_eq!(attrs["http.method"], "POST");
    assert_eq!(attrs["http.route"], "/ingest");
    assert_eq!(attrs["http.status_code"], 202);
    assert_eq!(
        count_spans(&pool).await,
        before + 1,
        "quantidade final de spans"
    );
    assert!(
        !row.attributes_json.contains("token"),
        "atributo vazou token"
    );
    assert_eq!(json!({"count": rows.len()})["count"], 1);
}

// ---------------------------------------------------------------------------------------------
// T3 — POSTs de trabalho (/run e /activities*) emitem o span do hub; GETs ficam de fora.
// ---------------------------------------------------------------------------------------------

fn post_json_uri(
    method: &str,
    uri: &str,
    body: Option<&str>,
    traceparent: Option<&str>,
) -> Request<Body> {
    let mut builder = Request::builder().method(method).uri(uri);
    if body.is_some() {
        builder = builder.header("content-type", "application/json");
    }
    if let Some(value) = traceparent {
        builder = builder.header("traceparent", value);
    }
    builder
        .body(Body::from(body.unwrap_or("").to_string()))
        .expect("request")
}

async fn call(
    app: &axum::Router,
    method: &str,
    uri: &str,
    body: Option<&str>,
    traceparent: Option<&str>,
) -> (StatusCode, Value) {
    let response = app
        .clone()
        .oneshot(post_json_uri(method, uri, body, traceparent))
        .await
        .expect("response");
    let status = response.status();
    let bytes = axum::body::to_bytes(response.into_body(), 1024 * 1024)
        .await
        .expect("body");
    (
        status,
        serde_json::from_slice(&bytes).unwrap_or(Value::Null),
    )
}

/// Um trace id novo a cada request: cada leg de trabalho tem o seu.
fn trace_id() -> String {
    uuid::Uuid::new_v4().simple().to_string()
}

fn traceparent_for(trace: &str) -> String {
    format!("00-{trace}-00f067aa0ba902b7-01")
}

async fn wait_trace(store: &SpanStore, trace: &str) -> Vec<nervature::spanstore::SpanRow> {
    for _ in 0..100 {
        let rows = store.by_trace_id(trace).await.expect("by trace");
        if !rows.is_empty() {
            return rows;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    Vec::new()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn posts_de_trabalho_gravam_span_e_gets_nao() {
    enable_otel();
    let dir = tempfile::tempdir().expect("tmpdir");
    let pool = db::init(dir.path().join("hub_work_span.db").to_str().unwrap())
        .await
        .expect("pool");
    db::create_topic(&pool, "media.imported", None)
        .await
        .expect("topic");
    db::create_topic(&pool, "not.classified", None)
        .await
        .expect("topic default");
    db::create_topic(&pool, "anime.scan", None)
        .await
        .expect("topic activities");
    let store = SpanStore::new(pool.clone());
    let app = router(state(pool.clone()));

    // ANTES: sem header, os POSTs de trabalho nao gravam span e a resposta nao muda.
    let (status_run_sem, body_sem) = call(&app, "POST", "/run", Some("{}"), None).await;
    assert_eq!(status_run_sem, StatusCode::SERVICE_UNAVAILABLE);
    let (status, _) = call(&app, "POST", "/activities", Some("{}"), None).await;
    assert_eq!(status, StatusCode::BAD_REQUEST);
    let (status, _) = call(
        &app,
        "POST",
        "/activities/nao-existe/pause",
        Some("{}"),
        None,
    )
    .await;
    assert_eq!(status, StatusCode::NOT_FOUND);
    assert_eq!(count_spans(&pool).await, 0, "sem header gravou span");

    // DURANTE: POST /run com traceparent -> 1 span com rota e status reais.
    let trace_run = trace_id();
    let (status_run, body_com) = call(
        &app,
        "POST",
        "/run",
        Some("{}"),
        Some(&traceparent_for(&trace_run)),
    )
    .await;
    assert_eq!(status_run, status_run_sem, "status do /run mudou");
    assert_eq!(status_run, StatusCode::SERVICE_UNAVAILABLE);
    assert_eq!(body_com, body_sem, "resposta do /run mudou com o header");
    let rows = wait_trace(&store, &trace_run).await;
    assert_eq!(
        rows.len(),
        1,
        "esperado 1 span do /run, veio {}",
        rows.len()
    );
    assert_eq!(rows[0].service, "nervature-hub");
    assert_eq!(rows[0].name, "hub.ingest");
    assert_eq!(rows[0].parent_span_id.as_deref(), Some("00f067aa0ba902b7"));
    let attrs: Value = serde_json::from_str(&rows[0].attributes_json).expect("attrs");
    assert_eq!(attrs["original_dst"], "172.23.0.2:8095");
    assert_eq!(attrs["http.method"], "POST");
    assert_eq!(attrs["http.route"], "/run");
    assert_eq!(attrs["http.status_code"], 503);
    assert!(!rows[0].attributes_json.contains("token"), "vazou token");

    // POST /activities valido com traceparent -> 1 span 201.
    let trace_create = trace_id();
    let activity = json!({
        "name": "T3 scan",
        "topic": "anime.scan",
        "payload": {"scope": "all"},
        "schedule": {"kind": "interval", "interval_minutes": 30}
    });
    let (status_create, body) = call(
        &app,
        "POST",
        "/activities",
        Some(&activity.to_string()),
        Some(&traceparent_for(&trace_create)),
    )
    .await;
    assert_eq!(status_create, StatusCode::CREATED, "body: {body}");
    let rows = wait_trace(&store, &trace_create).await;
    assert_eq!(rows.len(), 1, "esperado 1 span do create");
    let attrs: Value = serde_json::from_str(&rows[0].attributes_json).expect("attrs");
    assert_eq!(attrs["http.route"], "/activities");
    assert_eq!(attrs["http.status_code"], 201);

    // POST /activities/:id/{run,pause,resume} com traceparent -> 1 span cada, status real.
    for action in ["run", "pause", "resume"] {
        let trace = trace_id();
        let uri = format!("/activities/42/{action}");
        let (status, _) = call(
            &app,
            "POST",
            &uri,
            Some("{}"),
            Some(&traceparent_for(&trace)),
        )
        .await;
        assert_eq!(status, StatusCode::NOT_FOUND, "rota {uri}");
        let rows = wait_trace(&store, &trace).await;
        assert_eq!(rows.len(), 1, "esperado 1 span de {uri}");
        let attrs: Value = serde_json::from_str(&rows[0].attributes_json).expect("attrs");
        assert_eq!(attrs["http.method"], "POST");
        assert_eq!(attrs["http.route"], uri);
        assert_eq!(attrs["http.status_code"], 404);
        assert_eq!(attrs["original_dst"], "172.23.0.2:8095");
    }

    // Negativo: traceparent invalido em POST nao grava nada e nao muda a resposta.
    let spans_antes = count_spans(&pool).await;
    let (status_bad, _) = call(
        &app,
        "POST",
        "/activities",
        Some("{}"),
        Some("01-NOT-A-TRACEPARENT"),
    )
    .await;
    assert_eq!(status_bad, StatusCode::BAD_REQUEST, "validacao segue igual");
    tokio::time::sleep(Duration::from_millis(100)).await;
    assert_eq!(
        count_spans(&pool).await,
        spans_antes,
        "traceparent invalido gravou span"
    );

    // GETs ficam de fora, mesmo com header: /health e a listagem de atividades.
    let trace_health = trace_id();
    let (status, _) = call(
        &app,
        "GET",
        "/health",
        None,
        Some(&traceparent_for(&trace_health)),
    )
    .await;
    assert!(
        status.is_success() || status.is_server_error(),
        "health: {status}"
    );
    assert!(
        store
            .by_trace_id(&trace_health)
            .await
            .expect("by trace")
            .is_empty(),
        "GET /health gravou span"
    );
    let trace_list = trace_id();
    let (status, _) = call(
        &app,
        "GET",
        "/activities",
        None,
        Some(&traceparent_for(&trace_list)),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert!(
        store
            .by_trace_id(&trace_list)
            .await
            .expect("by trace")
            .is_empty(),
        "GET /activities gravou span"
    );
}
