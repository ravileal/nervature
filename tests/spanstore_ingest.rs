//! Task 3 — `POST /trace/spans/ingest`; dono do span do executor é o executor, não o hub.

use axum::body::Body;
use axum::http::{Method, Request, StatusCode};
use nervature::api::{self, AppState};
use nervature::cache::SubscriberCache;
use nervature::db;
use nervature::destinations::{DeliveryContext, Executor, ExecutorConfig, ExecutorLimits};
use nervature::mesh;
use nervature::otel::{configure, enabled, spans_writer_active};
use nervature::spanstore::SpanStore;
use serde_json::{json, Value};
use sqlx::SqlitePool;
use std::sync::Arc;
use tower::ServiceExt;

const TOKEN: &str = "token-ingest-spanstore";
const TRACE: &str = "4bf92f3577b34da6a3ce929d0e0e4736";
const SPAN_A: &str = "00f067aa0ba902b7";
const SPAN_B: &str = "b7ad6b7169203331";

fn state(pool: SqlitePool) -> AppState {
    let (recarga, _rx) = tokio::sync::watch::channel(0u64);
    AppState {
        logs: Default::default(),
        pool,
        cache: Arc::new(SubscriberCache::new()),
        recarga,
        hmac_secret: None,
        routes: Arc::new(std::sync::RwLock::new(None)),
        fila: nervature::fila::FilaAviso::nova(),
        http: nervature::dashboard::probe_client().expect("cliente de probe"),
        started: chrono::Utc::now(),
        stream: nervature::stream::StreamHub::new(),
        executor: None,
        mesh: mesh::MeshConfig {
            token: Some(TOKEN.to_string()),
            ..Default::default()
        },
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

/// Mesmo `run_command` do binário, com executor local (sem Docker) para o teste.
fn state_with_local_executor(pool: SqlitePool) -> AppState {
    let mut current = state(pool);
    current.mesh = mesh::MeshConfig::default();
    current.executor = Some(Arc::new(DeliveryContext {
        http: reqwest::Client::new(),
        executor: Executor::Local,
        config: ExecutorConfig {
            socket: String::new(),
            image: String::new(),
            network: String::new(),
            timeout_ms: 20_000,
            env: Vec::new(),
            peer_routes: String::new(),
            scripts: String::new(),
            bootstrap_dir: String::new(),
            stack_dir: String::new(),
            writable_root: String::new(),
            run_timeout_max_ms: 60_000,
            limits: Arc::new(std::sync::RwLock::new(ExecutorLimits::default())),
        },
        stream: nervature::stream::StreamHub::new(),
        group: None,
    }));
    current
}

async fn post_run(app: &axum::Router, command: &str) -> (StatusCode, String) {
    let body =
        serde_json::to_string(&json!({"command":command,"event":{"a":1}})).expect("payload do run");
    let response = app
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::POST)
                .uri("/run")
                .header("content-type", "application/json")
                .body(Body::from(body))
                .expect("request"),
        )
        .await
        .expect("oneshot");
    let status = response.status();
    let bytes = axum::body::to_bytes(response.into_body(), 1024 * 1024)
        .await
        .expect("body");
    (status, String::from_utf8(bytes.to_vec()).expect("utf-8"))
}

fn span(span_id: &str) -> Value {
    json!({
        "trace_id": TRACE,
        "span_id": span_id,
        "parent_id": SPAN_A,
        "name": "nervature.executor.task",
        "start_ns": 1733760000123456789u64,
        "duration_ns": 42100000u64,
        "status": "ok",
        "attributes": {"executor.image": "hub-executor:local", "task.id": "42"},
        "service": "nervature-executor"
    })
}

fn payload(spans: Vec<Value>) -> String {
    serde_json::to_string(&json!({ "spans": spans })).expect("payload")
}

async fn post(app: &axum::Router, body: String, token: bool) -> (StatusCode, String) {
    let mut builder = Request::builder()
        .method(Method::POST)
        .uri("/trace/spans/ingest")
        .header("content-type", "application/json");
    if token {
        builder = builder.header("x-mesh-token", TOKEN);
    }
    let response = app
        .clone()
        .oneshot(builder.body(Body::from(body)).expect("request"))
        .await
        .expect("oneshot");
    let status = response.status();
    let bytes = axum::body::to_bytes(response.into_body(), 1024 * 1024)
        .await
        .expect("body");
    (status, String::from_utf8(bytes.to_vec()).expect("utf-8"))
}

fn json(body: &str) -> Value {
    serde_json::from_str(body).unwrap_or_else(|err| panic!("JSON inválido: {body} ({err})"))
}

async fn span_count(pool: &SqlitePool) -> i64 {
    sqlx::query_scalar::<_, i64>("SELECT COUNT(*) FROM spans WHERE trace_id = ?")
        .bind(TRACE)
        .fetch_one(pool)
        .await
        .unwrap_or(0)
}

async fn table_count(pool: &SqlitePool, name: &str) -> i64 {
    sqlx::query_scalar::<_, i64>("SELECT COUNT(*) FROM sqlite_master WHERE type='table' AND name=?")
        .bind(name)
        .fetch_one(pool)
        .await
        .expect("sqlite_master")
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn ingest_and_executor_child_cover_all_states() {
    let dir = tempfile::tempdir().expect("tmpdir");
    let db_path = dir.path().join("ingest.db");
    let pool = db::init(db_path.to_str().expect("path"))
        .await
        .expect("pool de teste");
    let app = api::router(state(pool.clone()));

    // ANTES: desligado é inerte e nada é escrito.
    assert!(configure(false, None, 1.0)
        .expect("configure false")
        .is_none());
    assert!(!enabled());
    let (status, body) = post(&app, payload(vec![span(SPAN_A)]), true).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(json(&body), json!({"enabled":false,"accepted":0}));
    assert!(!body.contains(TOKEN));
    assert_eq!(
        table_count(&pool, "spans").await,
        0,
        "desligado criou tabela"
    );
    let (status, _) = post(&app, payload(vec![span(SPAN_A)]), false).await;
    assert_eq!(status, StatusCode::UNAUTHORIZED);

    // DURANTE: ligar o módulo e aceitar um lote válido.
    let previous = std::env::var_os("NERVATURE_SPAN_DB");
    std::env::set_var("NERVATURE_SPAN_DB", &db_path);
    let guard = configure(true, None, 1.0)
        .expect("configure true")
        .expect("guard");
    for _ in 0..50 {
        if spans_writer_active() {
            break;
        }
        tokio::task::yield_now().await;
    }

    // F4: o dono de `nervature.executor.task` é o executor, não o hub. O caminho real
    // `/run` deve propagar TRACEPARENT e NÃO gravar o span do executor — nem no sucesso,
    // nem na falha. ANTES: zero linhas. DURANTE/DEPOIS: zero linhas após cada run.
    std::env::set_var("PATH", "/usr/local/bin:/usr/bin:/bin");
    let run_app = api::router(state_with_local_executor(pool.clone()));
    let executor_rows = || async {
        if table_count(&pool, "spans").await == 0 {
            return 0;
        }
        sqlx::query_scalar::<_, i64>(
            "SELECT COUNT(*) FROM spans WHERE name = 'nervature.executor.task'",
        )
        .fetch_one(&pool)
        .await
        .expect("contagem de spans do executor")
    };
    assert_eq!(executor_rows().await, 0, "ANTES já havia span do executor");

    let (status, run_body) = post_run(&run_app, "env").await;
    assert_eq!(status, StatusCode::OK, "run falhou: {run_body}");
    let stdout = json(&run_body)["stdout"]
        .as_str()
        .expect("stdout do /run")
        .to_string();
    let traceparent = stdout
        .lines()
        .find_map(|line| line.strip_prefix("TRACEPARENT="))
        .expect("TRACEPARENT no stdout do /run");
    let parts: Vec<&str> = traceparent.split('-').collect();
    assert_eq!(parts.len(), 4);
    assert_eq!(parts[3], "01", "sampler 1.0 deve marcar amostrado");
    assert_eq!(
        executor_rows().await,
        0,
        "DURANTE: o hub gravou span do executor no `/run` (dono é o executor)"
    );

    let (status, failed_body) = post_run(&run_app, "false").await;
    assert_eq!(status, StatusCode::OK, "run falhou: {failed_body}");
    assert_eq!(
        executor_rows().await,
        0,
        "DEPOIS: o hub gravou span do executor no `/run` com falha"
    );

    let (status, body) = post(&app, payload(vec![span(SPAN_A), span(SPAN_B)]), true).await;
    assert_eq!(status, StatusCode::ACCEPTED, "lote válido: {body}");
    assert_eq!(json(&body)["accepted"], 2);
    assert!(!body.contains(TOKEN));
    let store = SpanStore::new(pool.clone());
    let rows = store.by_trace_id(TRACE).await.expect("leitura");
    assert_eq!(rows.len(), 2, "linhas não chegaram ao SQLite");
    assert_eq!(
        rows[0].attributes_json,
        r#"{"executor.image":"hub-executor:local","task.id":"42"}"#
    );
    assert_eq!(rows[0].parent_span_id.as_deref(), Some(SPAN_A));

    // DEPOIS: lote inválido é recusado por inteiro, sem escrita parcial.
    let mut bad = span(SPAN_A);
    bad["status"] = json!("weird");
    let (status, body) = post(&app, payload(vec![span(SPAN_B), bad]), true).await;
    assert_eq!(status, StatusCode::BAD_REQUEST);
    assert_eq!(json(&body)["error"], "invalid_span");
    assert_eq!(json(&body)["index"], 1);
    assert_eq!(json(&body)["field"], "status");
    assert_eq!(span_count(&pool).await, 2, "lote inválido gravou linha");

    // Overflow u64 → i64 é 400 sem ecoar o valor.
    let mut overflow = span(SPAN_A);
    overflow["start_ns"] = json!(i64::MAX as u64 + 1);
    let (status, body) = post(&app, payload(vec![overflow]), true).await;
    assert_eq!(status, StatusCode::BAD_REQUEST);
    assert_eq!(json(&body)["field"], "start_ns");
    assert!(!body.contains("9223372036854775808"));
    let mut overflow = span(SPAN_A);
    overflow["duration_ns"] = json!(i64::MAX as u64 + 1);
    let (status, body) = post(&app, payload(vec![overflow]), true).await;
    assert_eq!(status, StatusCode::BAD_REQUEST);
    assert_eq!(json(&body)["field"], "duration_ns");
    assert!(!body.contains("9223372036854775808"));
    assert_eq!(span_count(&pool).await, 2, "overflow gravou linha");

    // Review final: ids "todos zero" são rejeitados com 400 e field correto.
    let mut zero_trace = span(SPAN_A);
    zero_trace["trace_id"] = json!("0".repeat(32));
    let (status, body) = post(&app, payload(vec![zero_trace]), true).await;
    assert_eq!(status, StatusCode::BAD_REQUEST);
    assert_eq!(json(&body)["field"], "trace_id");
    let mut zero_span = span(SPAN_A);
    zero_span["span_id"] = json!("0".repeat(16));
    let (status, body) = post(&app, payload(vec![zero_span]), true).await;
    assert_eq!(status, StatusCode::BAD_REQUEST);
    assert_eq!(json(&body)["field"], "span_id");
    assert_eq!(span_count(&pool).await, 2, "ids zero gravaram linha");

    // Limites: 257 spans e corpo >512 KiB → 413 antes de qualquer escrita.
    let many: Vec<Value> = (0..257)
        .map(|index| span(&format!("{:016x}", index + 1)))
        .collect();
    let (status, body) = post(&app, payload(many), true).await;
    assert_eq!(status, StatusCode::PAYLOAD_TOO_LARGE, "{body}");
    let huge = format!(
        "{{\"spans\":[{},],\"pad\":\"{}\"}}",
        serde_json::to_string(&span(SPAN_A)).expect("span"),
        "x".repeat(600 * 1024)
    );
    let (status, _) = post(&app, huge, true).await;
    assert_eq!(status, StatusCode::PAYLOAD_TOO_LARGE);
    assert_eq!(span_count(&pool).await, 2, "limite excedido gravou linha");

    let (status, _) = post(&app, payload(vec![span(SPAN_A)]), false).await;
    assert_eq!(status, StatusCode::UNAUTHORIZED);
    assert_eq!(span_count(&pool).await, 2, "sem token gravou linha");

    // Dono único: o hub não expõe helper de criação do span do executor. Toda linha
    // `nervature.executor.task` deste trace veio do ingest do entrypoint (2 acima).
    let rows = store.by_trace_id(TRACE).await.expect("leitura final");
    assert_eq!(rows.len(), 2);
    assert!(rows
        .iter()
        .any(|row| row.parent_span_id.as_deref() == Some(SPAN_A)));

    drop(guard);
    match previous {
        Some(value) => std::env::set_var("NERVATURE_SPAN_DB", value),
        None => std::env::remove_var("NERVATURE_SPAN_DB"),
    }
}
