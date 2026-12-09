//! Task 3 — `POST /trace/spans/ingest` e child span do executor criado no hub.

use axum::body::Body;
use axum::http::{Method, Request, StatusCode};
use nervature::api::{self, AppState};
use nervature::cache::SubscriberCache;
use nervature::db;
use nervature::destinations::{DeliveryContext, Executor, ExecutorConfig, ExecutorLimits};
use nervature::mesh;
use nervature::otel::{
    configure, enabled, executor_child_span, spans_dropped_unsampled_total, spans_writer_active,
};
use nervature::spanstore::{is_valid_span_id, SpanStore};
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
        pool,
        cache: Arc::new(SubscriberCache::new()),
        recarga,
        hmac_secret: None,
        routes: None,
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
        pipeline_worker: None,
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
            scripts: String::new(),
            stack_dir: String::new(),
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
    assert!(
        executor_child_span(&format!("00-{TRACE}-{SPAN_A}-01")).is_none(),
        "desligado não pode criar filho"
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

    // F4: exercitar o wiring real de `run_command`, não helper + insert direto.
    std::env::set_var("PATH", "/usr/local/bin:/usr/bin:/bin");
    let run_app = api::router(state_with_local_executor(pool.clone()));
    let started = std::time::Instant::now();
    let (status, run_body) = post_run(&run_app, "env").await;
    assert_eq!(status, StatusCode::OK, "run falhou: {run_body}");
    eprintln!("run_command + child insert: {:?}", started.elapsed());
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
    let child_store = SpanStore::new(pool.clone());
    let child_rows = child_store
        .by_trace_id(parts[1])
        .await
        .expect("leitura do child do run");
    let child_row = child_rows
        .iter()
        .find(|row| row.name == "nervature.executor.task")
        .expect("run_command não gravou o child span");
    assert_eq!(child_row.trace_id, parts[1]);
    assert_eq!(child_row.parent_span_id.as_deref(), Some(parts[2]));
    assert_ne!(child_row.span_id, parts[2]);
    assert!(child_row.duration_ns > 0, "child sem duração medida");
    assert_eq!(
        child_row.status, "ok",
        "child não reflete o resultado do run"
    );

    // Falha do executor precisa chegar ao child (e ao wide) como status/error.message.
    let (status, failed_body) = post_run(&run_app, "false").await;
    assert_eq!(status, StatusCode::OK, "run falhou: {failed_body}");
    // `false` não imprime stdout; localizar o child pelo status gravado.
    let failed_rows: Vec<_> = sqlx::query_as::<_, nervature::spanstore::SpanRow>(
        "SELECT trace_id, span_id, parent_span_id, name, start_ns, duration_ns, \
         status, attributes_json, service, created_at FROM spans \
         WHERE name = 'nervature.executor.task' AND status = 'error'",
    )
    .fetch_all(&pool)
    .await
    .expect("leitura do child com falha");
    let failed_child = failed_rows.first().expect("child do run com falha");
    assert_eq!(failed_child.status, "error");
    assert!(
        failed_child.attributes_json.contains("error.message"),
        "mensagem de erro ausente: {}",
        failed_child.attributes_json
    );
    assert!(failed_child.duration_ns > 0);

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

    // Child span do executor: mesmo trace_id, pai recebido, span_id novo; 00 não gera.
    let child = executor_child_span(&format!("00-{TRACE}-{SPAN_A}-01")).expect("filho amostrado");
    assert_eq!(child.trace_id, TRACE);
    assert_eq!(child.parent_span_id.as_deref(), Some(SPAN_A));
    assert_ne!(child.span_id, SPAN_A);
    assert!(is_valid_span_id(&child.span_id));
    assert_eq!(child.name, "nervature.executor.task");
    assert_eq!(child.status, "unset");
    assert_eq!(child.service, "nervature");

    let unsampled_before = spans_dropped_unsampled_total();
    assert!(executor_child_span(&format!("00-{TRACE}-{SPAN_A}-00")).is_none());
    assert_eq!(spans_dropped_unsampled_total(), unsampled_before + 1);
    assert!(executor_child_span("traceparent malformado").is_none());
    assert_eq!(
        spans_dropped_unsampled_total(),
        unsampled_before + 1,
        "malformado não conta como não amostrado"
    );

    store
        .insert_batch(vec![child])
        .await
        .expect("gravação direta do filho");
    let rows = store.by_trace_id(TRACE).await.expect("leitura final");
    assert_eq!(rows.len(), 3);
    assert!(rows
        .iter()
        .any(|row| row.parent_span_id.as_deref() == Some(SPAN_A)));

    drop(guard);
    match previous {
        Some(value) => std::env::set_var("NERVATURE_SPAN_DB", value),
        None => std::env::remove_var("NERVATURE_SPAN_DB"),
    }
}
