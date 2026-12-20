//! Task 3 — cancel API: queued/waiting_lock, approval waiting, and edge cases.

use axum::body::Body;
use axum::http::{Method, Request, StatusCode};
use axum::Router;
use chrono::Utc;
use serde_json::{json, Value};
use sqlx::SqlitePool;
use std::os::unix::fs::PermissionsExt;
use std::path::Path;
use std::sync::Arc;
use std::time::{Duration, Instant};
use tokio::sync::watch;
use tower::ServiceExt;

use nervature::api::AppState;
use nervature::cache::SubscriberCache;
use nervature::db;
use nervature::destinations::{DeliveryContext, Executor, ExecutorConfig};
use nervature::fila::FilaAviso;
use nervature::pipelines::{PipelineWorker, QueueOptions};
use nervature::provision;
use nervature::routes::EventsConfig;
use nervature::stream::StreamHub;

const TEST_TOKEN: &str = "test-token";

async fn pool_test(name: &str) -> SqlitePool {
    let path = std::env::temp_dir().join(format!(
        "hub-pipeline-cancel-api-{}-{}.db",
        name,
        std::process::id()
    ));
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
            timeout_ms: 10_000,
            env: Vec::new(),
            peer_routes: String::new(),
            scripts: String::new(),
            bootstrap_dir: String::new(),
            stack_dir: String::new(),
            writable_root: String::new(),
            run_timeout_max_ms: 10_000,
            limits: Arc::new(std::sync::RwLock::new(
                nervature::destinations::ExecutorLimits::default(),
            )),
        },
        stream: StreamHub::new(),
        group: None,
    })
}

fn state(pool: SqlitePool, worker: Option<Arc<PipelineWorker>>) -> AppState {
    let (recarga, _rx) = watch::channel(0u64);
    AppState {
        logs: Default::default(),
        pool,
        cache: Arc::new(SubscriberCache::new()),
        recarga,
        hmac_secret: None,
        routes: Arc::new(std::sync::RwLock::new(None)),
        fila: FilaAviso::nova(),
        http: nervature::dashboard::probe_client().expect("probe client"),
        started: Utc::now(),
        stream: StreamHub::new(),
        executor: None,
        mesh: nervature::mesh::MeshConfig {
            name: Some("node-a".into()),
            token: Some(TEST_TOKEN.to_string()),
            ..Default::default()
        },
        group_gate: None,
        ephemeral: None,
        mdns: Arc::new(std::sync::RwLock::new(None)),
        mdns_config: Arc::new(std::sync::RwLock::new(Default::default())),
        legacy_mdns: Arc::new(std::sync::RwLock::new(None)),
        pipeline_worker: worker,
        pipeline_events: std::sync::Arc::new(nervature::pipeline_events::PipelineEventHub::default()),
        nginx: None,
        config_path: std::path::PathBuf::new(),
        executor_scripts: std::path::PathBuf::new(),
        reload_lock: Arc::new(tokio::sync::Mutex::new(())),
    }
}

fn app(pool: SqlitePool, worker: Option<Arc<PipelineWorker>>) -> Router {
    nervature::api::router(state(pool, worker))
}

async fn send(app: &Router, method: Method, uri: &str, body: Option<Value>) -> (StatusCode, Value) {
    let mut builder = Request::builder()
        .method(method)
        .uri(uri)
        .header("x-mesh-token", TEST_TOKEN);
    let body = match body {
        Some(value) => {
            builder = builder.header("content-type", "application/json");
            Body::from(value.to_string())
        }
        None => Body::empty(),
    };
    let resp = app
        .clone()
        .oneshot(builder.body(body).expect("request"))
        .await
        .expect("response");
    let status = resp.status();
    let bytes = axum::body::to_bytes(resp.into_body(), usize::MAX)
        .await
        .expect("body bytes");
    let json: Value = serde_json::from_slice(&bytes).unwrap_or_else(|_| json!({}));
    (status, json)
}

async fn send_no_token(app: &Router, method: Method, uri: &str) -> (StatusCode, Value) {
    let resp = app
        .clone()
        .oneshot(
            Request::builder()
                .method(method)
                .uri(uri)
                .body(Body::empty())
                .expect("request"),
        )
        .await
        .expect("response");
    let status = resp.status();
    let bytes = axum::body::to_bytes(resp.into_body(), usize::MAX)
        .await
        .expect("body bytes");
    let json: Value = serde_json::from_slice(&bytes).unwrap_or_else(|_| json!({}));
    (status, json)
}

async fn seed(pool: &SqlitePool, config: Value) {
    let cfg: EventsConfig = serde_json::from_value(config).expect("config parses");
    provision::aplicar(pool, &cfg, false, false)
        .await
        .expect("seed");
}

fn script(dir: &Path, name: &str, body: &str) -> String {
    let path = dir.join(name);
    std::fs::write(&path, format!("#!/bin/sh\n{body}\n")).expect("write script");
    let mut perms = std::fs::metadata(&path).expect("metadata").permissions();
    perms.set_mode(0o755);
    std::fs::set_permissions(&path, perms).expect("chmod");
    path.to_str().expect("utf8 path").to_string()
}

macro_rules! wait_for {
    ($what:expr, $cond:expr) => {{
        let deadline = Instant::now() + Duration::from_secs(12);
        loop {
            if $cond {
                break;
            }
            assert!(Instant::now() < deadline, "timeout waiting for {}", $what);
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    }};
}

async fn status_of(pool: &SqlitePool, run_id: i64) -> String {
    sqlx::query_scalar("SELECT status FROM pipeline_runs WHERE id = ?")
        .bind(run_id)
        .fetch_one(pool)
        .await
        .expect("status")
}

#[tokio::test]
async fn cancel_waiting_lock_run_via_api_never_executes_script_and_is_idempotent() {
    let pool = pool_test("waiting-lock").await;
    let dir = tempfile::tempdir().expect("dir");
    let marker = dir.path().join("second-ran.txt");
    let hold = script(dir.path(), "hold.sh", "sleep 2; echo ok");
    let mark = script(
        dir.path(),
        "mark.sh",
        &format!("echo ran > {}", marker.display()),
    );

    seed(
        &pool,
        json!({
            "version": 1,
            "pipelines": [
                {
                    "slug": "holder", "name": "Holder",
                    "stages": [{"name":"run","command": hold, "timeout_ms": 10000}],
                    "locks": ["stack:anime2"]
                },
                {
                    "slug": "waiter", "name": "Waiter",
                    "stages": [{"name":"run","command": mark, "timeout_ms": 10000}],
                    "locks": ["stack:anime2"]
                }
            ]
        }),
    )
    .await;

    let worker = Arc::new(PipelineWorker::spawn_with_options(
        pool.clone(),
        ctx_local(),
        FilaAviso::nova(),
        2,
        QueueOptions {
            tick: Duration::from_millis(30),
            lock_ttl: Duration::from_secs(30),
            health_timeout: Duration::from_millis(200),
        },
    ));
    let app = app(pool.clone(), Some(worker.clone()));

    let (s1, b1) = send(&app, Method::POST, "/pipelines/holder/run", Some(json!({"input":{}}))).await;
    assert_eq!(s1, StatusCode::ACCEPTED);
    let r1 = b1["run_id"].as_i64().expect("r1");
    wait_for!("holder running", status_of(&pool, r1).await == "running");

    let (s2, b2) = send(&app, Method::POST, "/pipelines/waiter/run", Some(json!({"input":{}}))).await;
    assert_eq!(s2, StatusCode::ACCEPTED);
    let r2 = b2["run_id"].as_i64().expect("r2");
    wait_for!("waiter waiting_lock", status_of(&pool, r2).await == "waiting_lock");

    // BEFORE/DURING: blocked, no marker.
    assert!(!marker.exists(), "waiting_lock run must not execute before cancel");

    let (sc, bc) = send(&app, Method::POST, &format!("/pipeline-runs/{r2}/cancel"), None).await;
    assert_eq!(sc, StatusCode::ACCEPTED, "cancel: {bc}");
    assert_eq!(bc["run_id"], r2);
    assert_eq!(bc["status"], "cancelled");
    assert_eq!(bc["cancel_requested"], true);

    let (status, err, finished, cancelled_at): (String, Option<String>, Option<String>, Option<String>) =
        sqlx::query_as("SELECT status, error, finished_at, cancelled_at FROM pipeline_runs WHERE id = ?")
            .bind(r2)
            .fetch_one(&pool)
            .await
            .expect("row");
    // AFTER: cancelled, no generic failure error, timestamps present, script never ran.
    assert_eq!(status, "cancelled");
    assert!(err.is_none(), "cancel must not set generic failure error: {err:?}");
    assert!(finished.is_some(), "finished_at must be set");
    assert!(cancelled_at.is_some(), "cancelled_at must be set");
    tokio::time::sleep(Duration::from_millis(300)).await;
    assert!(!marker.exists(), "cancelled waiting_lock run must never execute script");

    // Idempotent second cancel.
    let (sc2, bc2) = send(&app, Method::POST, &format!("/pipeline-runs/{r2}/cancel"), None).await;
    assert_eq!(sc2, StatusCode::OK, "second cancel: {bc2}");
    assert_eq!(bc2["status"], "cancelled");
    assert_eq!(status_of(&pool, r2).await, "cancelled");

    worker.shutdown().await;
}

#[tokio::test]
async fn cancel_waiting_approval_run_via_api_finishes_cancelled() {
    let pool = pool_test("approval").await;
    let dir = tempfile::tempdir().expect("dir");
    let ok = script(dir.path(), "ok.sh", "echo ok");
    seed(
        &pool,
        json!({
            "version": 1,
            "pipelines": [{
                "slug": "manual-pipe", "name": "Manual",
                "stages": [
                    {"name":"gate","manual": true},
                    {"name":"after","command": ok, "timeout_ms": 5000}
                ]
            }]
        }),
    )
    .await;

    let worker = Arc::new(PipelineWorker::spawn_with_options(
        pool.clone(),
        ctx_local(),
        FilaAviso::nova(),
        1,
        QueueOptions {
            tick: Duration::from_millis(30),
            lock_ttl: Duration::from_secs(30),
            health_timeout: Duration::from_millis(200),
        },
    ));
    let app = app(pool.clone(), Some(worker.clone()));

    let (s, b) = send(&app, Method::POST, "/pipelines/manual-pipe/run", Some(json!({"input":{}}))).await;
    assert_eq!(s, StatusCode::ACCEPTED);
    let run_id = b["run_id"].as_i64().expect("run_id");

    // BEFORE/DURING: run is waiting for approval.
    wait_for!("waiting approval", status_of(&pool, run_id).await == "waiting");

    let (sc, bc) = send(&app, Method::POST, &format!("/pipeline-runs/{run_id}/cancel"), None).await;
    assert_eq!(sc, StatusCode::ACCEPTED, "cancel: {bc}");
    assert_eq!(bc["cancel_requested"], true);

    wait_for!("cancelled", status_of(&pool, run_id).await == "cancelled");
    let (status, finished, cancelled_at): (String, Option<String>, Option<String>) =
        sqlx::query_as("SELECT status, finished_at, cancelled_at FROM pipeline_runs WHERE id = ?")
            .bind(run_id)
            .fetch_one(&pool)
            .await
            .expect("row");
    assert_eq!(status, "cancelled");
    assert!(finished.is_some());
    assert!(cancelled_at.is_some());
    // Next stage must not have been executed: only the manual step exists.
    let step_count: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM pipeline_steps WHERE run_id = ?")
        .bind(run_id)
        .fetch_one(&pool)
        .await
        .expect("count");
    let after_count: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM pipeline_steps WHERE run_id = ? AND name = 'after'")
        .bind(run_id)
        .fetch_one(&pool)
        .await
        .expect("after count");
    assert_eq!(step_count, 1, "only manual step should exist");
    assert_eq!(after_count, 0, "after stage must not execute");

    worker.shutdown().await;
}

#[tokio::test]
async fn cancel_edge_cases_404_409_and_token_enforced() {
    let pool = pool_test("edges").await;
    let dir = tempfile::tempdir().expect("dir");
    let ok = script(dir.path(), "ok.sh", "echo ok");
    seed(
        &pool,
        json!({
            "version": 1,
            "pipelines": [{"slug":"p","name":"P","stages":[{"name":"s","command": ok, "timeout_ms": 5000}]}]
        }),
    )
    .await;

    let worker = Arc::new(PipelineWorker::spawn_with_options(
        pool.clone(),
        ctx_local(),
        FilaAviso::nova(),
        1,
        QueueOptions {
            tick: Duration::from_millis(30),
            lock_ttl: Duration::from_secs(30),
            health_timeout: Duration::from_millis(200),
        },
    ));
    let app = app(pool.clone(), Some(worker.clone()));

    // 404
    let (s404, b404) = send(&app, Method::POST, "/pipeline-runs/999999/cancel", None).await;
    assert_eq!(s404, StatusCode::NOT_FOUND, "404: {b404}");
    assert_eq!(b404["error"], "pipeline_run_not_found");

    // create and wait terminal
    let (s, b) = send(&app, Method::POST, "/pipelines/p/run", Some(json!({"input":{}}))).await;
    assert_eq!(s, StatusCode::ACCEPTED);
    let run_id = b["run_id"].as_i64().expect("run_id");
    wait_for!("succeeded", status_of(&pool, run_id).await == "succeeded");

    // 409 terminal
    let (s409, b409) = send(&app, Method::POST, &format!("/pipeline-runs/{run_id}/cancel"), None).await;
    assert_eq!(s409, StatusCode::CONFLICT, "409: {b409}");
    assert_eq!(b409["error"], "run_not_cancellable");
    assert_eq!(b409["status"], "succeeded");
    assert_eq!(b409["cancel_requested"], false);

    // token missing rejected (401) when configured
    let (s401, b401) = send_no_token(&app, Method::POST, &format!("/pipeline-runs/{run_id}/cancel")).await;
    assert_eq!(s401, StatusCode::UNAUTHORIZED, "token missing: {b401}");

    // token invalid rejected
    let resp = app
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::POST)
                .uri(format!("/pipeline-runs/{run_id}/cancel"))
                .header("x-mesh-token", "wrong")
                .body(Body::empty())
                .expect("request"),
        )
        .await
        .expect("response");
    assert_eq!(resp.status(), StatusCode::UNAUTHORIZED, "wrong token");

    worker.shutdown().await;
}
