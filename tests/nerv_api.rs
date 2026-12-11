//! Fail-closed auth of `POST /pipelines/{slug}/run` (Task 3, half A).
//!
//! The guard is a route layer, not a handler check: without a configured `x-mesh-token` the route
//! stays closed (401) even before the body extractor runs, `?token=` never authenticates, and the
//! read routes (`GET .../runs`) keep working without a token.

use axum::body::Body;
use axum::http::{Method, Request, StatusCode};
use axum::Router;
use serde_json::{json, Value};
use sqlx::SqlitePool;
use std::sync::Arc;
use tokio::sync::watch;
use tower::ServiceExt;

use nervature::api::AppState;
use nervature::cache::SubscriberCache;
use nervature::db;
use nervature::destinations::{DeliveryContext, Executor, ExecutorConfig};
use nervature::fila::FilaAviso;
use nervature::mesh::MeshConfig;
use nervature::pipelines::PipelineWorker;
use nervature::provision;
use nervature::routes::EventsConfig;
use nervature::stream::StreamHub;

const SLUG: &str = "anime-tracker";

async fn pool_test(name: &str) -> SqlitePool {
    let path =
        std::env::temp_dir().join(format!("hub-nerv-api-{}-{}.db", name, std::process::id()));
    let _ = std::fs::remove_file(&path);
    db::init(path.to_str().expect("path")).await.expect("db")
}

fn ctx_local() -> Arc<DeliveryContext> {
    Arc::new(DeliveryContext {
        http: reqwest::Client::new(),
        executor: Executor::Local,
        config: ExecutorConfig {
            socket: String::new(),
            image: String::new(),
            network: String::new(),
            timeout_ms: 5_000,
            env: Vec::new(),
            scripts: String::new(),
            stack_dir: String::new(),
            run_timeout_max_ms: 5_000,
            limits: std::sync::Arc::new(std::sync::RwLock::new(
                nervature::destinations::ExecutorLimits::default(),
            )),
        },
        stream: StreamHub::new(),
        group: None,
    })
}

/// Worker whose loop is already stopped: `request` enqueues a run, nothing claims it.
fn inert_worker(pool: &SqlitePool) -> Arc<PipelineWorker> {
    let (_tx, rx) = watch::channel(true);
    Arc::new(PipelineWorker::spawn_with_shutdown(
        pool.clone(),
        ctx_local(),
        FilaAviso::nova(),
        1,
        rx,
    ))
}

fn state(pool: SqlitePool, token: Option<&str>, worker: Option<Arc<PipelineWorker>>) -> AppState {
    let (recarga, _rx) = tokio::sync::watch::channel(0u64);
    AppState {
        pool,
        cache: Arc::new(SubscriberCache::new()),
        recarga,
        hmac_secret: None,
        routes: None,
        fila: FilaAviso::nova(),
        http: nervature::dashboard::probe_client().expect("probe client"),
        started: chrono::Utc::now(),
        stream: StreamHub::new(),
        executor: None,
        mesh: MeshConfig {
            name: Some("node-a".into()),
            token: token.map(str::to_string),
            ..Default::default()
        },
        group_gate: None,
        ephemeral: None,
        mdns: None,
        mdns_config: Default::default(),
        pipeline_worker: worker,
        nginx: None,
    }
}

async fn app(pool: SqlitePool, token: Option<&str>, worker: Option<Arc<PipelineWorker>>) -> Router {
    nervature::api::router(state(pool, token, worker))
}

async fn seed_pipeline(pool: &SqlitePool) {
    let cfg: EventsConfig = serde_json::from_value(json!({
        "topics": {},
        "pipelines": [{
            "slug": SLUG,
            "name": "Anime tracker",
            "stages": [{"name": "capture", "command": "pipeline-capture"}]
        }]
    }))
    .expect("config parses");
    provision::aplicar(pool, &cfg, false, false)
        .await
        .expect("seed pipeline");
}

async fn runs_count(pool: &SqlitePool) -> i64 {
    sqlx::query_scalar("SELECT COUNT(*) FROM pipeline_runs")
        .fetch_one(pool)
        .await
        .expect("count runs")
}

async fn send(
    app: &Router,
    method: Method,
    uri: &str,
    token: Option<&str>,
    body: Option<Value>,
) -> (StatusCode, Value) {
    let mut builder = Request::builder().method(method).uri(uri);
    if let Some(token) = token {
        builder = builder.header("x-mesh-token", token);
    }
    let body = match body {
        Some(value) => {
            builder = builder.header("content-type", "application/json");
            Body::from(value.to_string())
        }
        None => Body::empty(),
    };
    let response = app
        .clone()
        .oneshot(builder.body(body).expect("request"))
        .await
        .expect("response");
    let status = response.status();
    let bytes = axum::body::to_bytes(response.into_body(), usize::MAX)
        .await
        .expect("body");
    let value = serde_json::from_slice(&bytes)
        .unwrap_or_else(|_| json!({"raw": String::from_utf8_lossy(&bytes).to_string()}));
    (status, value)
}

// 1. No configured token + no header -> 401 and no run created.
#[tokio::test]
async fn no_configured_token_closes_run_and_creates_nothing() {
    let pool = pool_test("no-token").await;
    seed_pipeline(&pool).await;
    let app = app(pool.clone(), None, Some(inert_worker(&pool))).await;

    let (status, body) = send(
        &app,
        Method::POST,
        &format!("/pipelines/{SLUG}/run"),
        None,
        Some(json!({"url": "x"})),
    )
    .await;
    assert_eq!(status, StatusCode::UNAUTHORIZED, "body: {body}");
    assert_eq!(body["error"], json!("unauthorized"));

    // Negative: the request never reached the handler, so nothing was enqueued.
    assert_eq!(runs_count(&pool).await, 0);

    // 2. A configured-nowhere hub stays closed even when a header is sent.
    let (status, _) = send(
        &app,
        Method::POST,
        &format!("/pipelines/{SLUG}/run"),
        Some("anything"),
        None,
    )
    .await;
    assert_eq!(status, StatusCode::UNAUTHORIZED);
    assert_eq!(runs_count(&pool).await, 0);
}

// 3-5. Configured token: missing, wrong, or query-only must all fail closed.
#[tokio::test]
async fn configured_token_rejects_missing_wrong_and_query_tokens() {
    let pool = pool_test("bad-token").await;
    seed_pipeline(&pool).await;
    let app = app(pool.clone(), Some("secret"), Some(inert_worker(&pool))).await;
    let uri = format!("/pipelines/{SLUG}/run");

    for token in [None, Some("wrong"), Some("")] {
        let (status, body) = send(&app, Method::POST, &uri, token, Some(json!({"url": "x"}))).await;
        assert_eq!(status, StatusCode::UNAUTHORIZED, "token {token:?}: {body}");
        assert_eq!(body["error"], json!("unauthorized"));
    }

    // `?token=` is a query value, never an authenticator.
    let (status, body) = send(
        &app,
        Method::POST,
        &format!("{uri}?token=secret"),
        None,
        Some(json!({"url": "x"})),
    )
    .await;
    assert_eq!(status, StatusCode::UNAUTHORIZED, "body: {body}");

    // Negative: no unauthorized attempt created a run.
    assert_eq!(runs_count(&pool).await, 0);
}

// 6. Correct token -> accepted and exactly one run.
#[tokio::test]
async fn correct_token_accepts_and_enqueues_one_run() {
    let pool = pool_test("ok-token").await;
    seed_pipeline(&pool).await;
    let app = app(pool.clone(), Some("secret"), Some(inert_worker(&pool))).await;

    let (status, body) = send(
        &app,
        Method::POST,
        &format!("/pipelines/{SLUG}/run"),
        Some("secret"),
        Some(json!({"url": "manual-1"})),
    )
    .await;
    assert_eq!(status, StatusCode::ACCEPTED, "body: {body}");
    assert!(body["run_id"].as_i64().is_some(), "body: {body}");
    assert_eq!(runs_count(&pool).await, 1);

    // Empty body with the right token is still a valid run (no input).
    let (status, body) = send(
        &app,
        Method::POST,
        &format!("/pipelines/{SLUG}/run"),
        Some("secret"),
        None,
    )
    .await;
    assert_eq!(status, StatusCode::ACCEPTED, "body: {body}");
    assert_eq!(runs_count(&pool).await, 2);
}

// 7. Correct token + unknown slug -> 404, no orphan run.
#[tokio::test]
async fn correct_token_unknown_slug_is_404_without_orphan_run() {
    let pool = pool_test("unknown-slug").await;
    seed_pipeline(&pool).await;
    let app = app(pool.clone(), Some("secret"), Some(inert_worker(&pool))).await;

    let (status, body) = send(
        &app,
        Method::POST,
        "/pipelines/does-not-exist/run",
        Some("secret"),
        None,
    )
    .await;
    assert_eq!(status, StatusCode::NOT_FOUND, "body: {body}");
    assert_eq!(body["error"], json!("pipeline_not_found"));
    assert_eq!(
        runs_count(&pool).await,
        0,
        "no orphan run for a missing slug"
    );
}

// 8. Auth does not leak into the read routes.
#[tokio::test]
async fn read_routes_stay_open_with_token_configured() {
    let pool = pool_test("read-open").await;
    seed_pipeline(&pool).await;
    let app = app(pool.clone(), Some("secret"), Some(inert_worker(&pool))).await;

    let (status, body) = send(
        &app,
        Method::GET,
        &format!("/pipelines/{SLUG}/runs"),
        None,
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK, "body: {body}");

    let (status, _) = send(&app, Method::GET, "/pipelines", None, None).await;
    assert_eq!(status, StatusCode::OK);

    // Negative: the write route still requires the token (the layer is route-scoped).
    let (status, _) = send(
        &app,
        Method::POST,
        &format!("/pipelines/{SLUG}/run"),
        None,
        Some(json!({})),
    )
    .await;
    assert_eq!(status, StatusCode::UNAUTHORIZED);
}

// 9. Auth runs before the body extractor: empty body without token is 401, not 400/415.
#[tokio::test]
async fn empty_body_without_token_is_401_not_400_or_415() {
    let pool = pool_test("empty-body").await;
    seed_pipeline(&pool).await;
    let app = app(pool.clone(), Some("secret"), Some(inert_worker(&pool))).await;

    let (status, body) = send(
        &app,
        Method::POST,
        &format!("/pipelines/{SLUG}/run"),
        None,
        None,
    )
    .await;
    assert_eq!(status, StatusCode::UNAUTHORIZED, "body: {body}");
    assert_ne!(status, StatusCode::BAD_REQUEST);
    assert_ne!(status, StatusCode::UNSUPPORTED_MEDIA_TYPE);
    assert_eq!(runs_count(&pool).await, 0);
}
