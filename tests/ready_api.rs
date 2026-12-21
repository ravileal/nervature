//! `GET /ready` readiness gate (hub smooth deploy, Task 2).
//!
//! One sequential test on purpose: readiness is a process-wide flag, so the before/during/
//! after states (boot not complete → ready with a healthy pool → ready flag up but pool
//! closed) run in order on the same router instead of racing parallel tests through the
//! shared static. `/health` is asserted unchanged at the ready stage.

use axum::body::Body;
use axum::http::{Request, StatusCode};
use axum::Router;
use serde_json::Value;
use sqlx::SqlitePool;
use std::sync::Arc;
use tower::ServiceExt;

use nervature::api::{router, set_ready, AppState};
use nervature::cache::SubscriberCache;
use nervature::db;

fn app_state(pool: SqlitePool) -> AppState {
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

async fn get(app: Router, uri: &str) -> (StatusCode, Value) {
    let request = Request::builder()
        .method("GET")
        .uri(uri)
        .body(Body::empty())
        .expect("request");
    let response = app.oneshot(request).await.expect("response");
    let status = response.status();
    let bytes = axum::body::to_bytes(response.into_body(), usize::MAX)
        .await
        .expect("body");
    let value = serde_json::from_slice(&bytes).unwrap_or(Value::Null);
    (status, value)
}

#[tokio::test]
async fn ready_gate_tracks_boot_state_and_pool_health() {
    let dir = tempfile::tempdir().expect("criando diretorio temporario");
    let pool = db::init(dir.path().join("ready.db").to_str().unwrap())
        .await
        .expect("abrindo sqlite temporario");
    let app = router(app_state(pool.clone()));

    // ANTES: boot nao concluido — pool sao, mas a flag de prontidao esta' baixa.
    set_ready(false);
    let (status, body) = get(app.clone(), "/ready").await;
    assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE);
    assert_eq!(body["ready"], Value::Bool(false));
    assert!(
        body["reason"].as_str().is_some_and(|r| !r.is_empty()),
        "503 carrega reason: {body}"
    );

    // DURANTE/DEPOIS do boot: flag alta e pool respondendo -> 200 pronto.
    set_ready(true);
    let (status, body) = get(app.clone(), "/ready").await;
    assert_eq!(status, StatusCode::OK, "body: {body}");
    assert_eq!(body["ready"], Value::Bool(true));
    assert_eq!(body["version"], env!("CARGO_PKG_VERSION"));

    // /health segue o contrato constante de liveness, sem tocar em pool nem flag.
    let (status, body) = get(app.clone(), "/health").await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(body["ok"], Value::Bool(true));
    assert_eq!(body["version"], env!("CARGO_PKG_VERSION"));
    assert!(
        body["uptime_s"]
            .as_i64()
            .is_some_and(|seconds| seconds >= 0),
        "uptime_s presente e nao negativo: {body}"
    );

    // Pool fechado com a flag alta: 503 com reason de banco, nunca 200.
    pool.close().await;
    let (status, body) = get(app, "/ready").await;
    assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE, "body: {body}");
    assert_eq!(body["ready"], Value::Bool(false));
    let reason = body["reason"].as_str().expect("reason presente no 503");
    assert!(
        reason.contains("database"),
        "reason nomeia o banco indisponivel: {reason}"
    );

    // Nao vazar a flag alta para testes futuros neste mesmo binario.
    set_ready(false);
}
