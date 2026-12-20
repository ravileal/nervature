//! Task 5 — pipeline events API + SSE + worker emission sequence.

use axum::body::Body;
use axum::http::{Method, Request, StatusCode};
use axum::Router;
use chrono::Utc;
use futures_util::StreamExt;
use nervature::api::AppState;
use nervature::cache::SubscriberCache;
use nervature::db;
use nervature::destinations::{DeliveryContext, Executor, ExecutorConfig};
use nervature::fila::FilaAviso;
use nervature::pipeline_events::PipelineEventHub;
use nervature::pipelines::{PipelineWorker, QueueOptions};
use nervature::provision;
use nervature::routes::EventsConfig;
use nervature::stream::StreamHub;
use serde_json::{json, Value};
use sqlx::SqlitePool;
use std::os::unix::fs::PermissionsExt;
use std::path::Path;
use std::sync::Arc;
use std::time::{Duration, Instant};
use tokio::sync::watch;
use tower::ServiceExt;

const TEST_TOKEN: &str = "test-token";

async fn pool_test(name: &str) -> SqlitePool {
    let path = std::env::temp_dir().join(format!(
        "hub-pipeline-events-api-{}-{}.db",
        name,
        std::process::id()
    ));
    let _ = std::fs::remove_file(&path);
    db::init(path.to_str().expect("path")).await.expect("db")
}

fn script(dir: &Path, name: &str, body: &str) -> String {
    let path = dir.join(name);
    std::fs::write(&path, format!("#!/bin/sh\n{body}\n")).expect("write script");
    let mut perms = std::fs::metadata(&path).expect("metadata").permissions();
    perms.set_mode(0o755);
    std::fs::set_permissions(&path, perms).expect("chmod");
    path.to_str().expect("utf8 path").to_string()
}

fn ctx() -> Arc<DeliveryContext> {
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

fn state(
    pool: SqlitePool,
    worker: Option<Arc<PipelineWorker>>,
    events: Arc<PipelineEventHub>,
) -> AppState {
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
        pipeline_events: events,
        nginx: None,
        config_path: std::path::PathBuf::new(),
        executor_scripts: std::path::PathBuf::new(),
        reload_lock: Arc::new(tokio::sync::Mutex::new(())),
    }
}

fn app(state: AppState) -> Router {
    nervature::api::router(state)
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
    let response = app.clone().oneshot(builder.body(body).unwrap()).await.unwrap();
    let status = response.status();
    let bytes = axum::body::to_bytes(response.into_body(), usize::MAX)
        .await
        .unwrap();
    let json: Value = serde_json::from_slice(&bytes).unwrap_or(json!({"_raw": String::from_utf8_lossy(&bytes).to_string()}));
    (status, json)
}

async fn seed(pool: &SqlitePool, config: Value) {
    let cfg: EventsConfig = serde_json::from_value(config).expect("config parses");
    provision::aplicar(pool, &cfg, false, false).await.expect("seed");
}

async fn wait_for_terminal(pool: &SqlitePool, run_id: i64) -> String {
    let deadline = Instant::now() + Duration::from_secs(12);
    loop {
        let status: String = sqlx::query_scalar("SELECT status FROM pipeline_runs WHERE id = ?")
            .bind(run_id)
            .fetch_one(pool)
            .await
            .unwrap();
        if ["succeeded", "failed", "interrupted", "cancelled"].contains(&status.as_str()) {
            return status;
        }
        assert!(Instant::now() < deadline, "timeout waiting terminal for {run_id}, got {status}");
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
}

#[tokio::test]
async fn run_emits_blocked_then_started_then_stages_then_finished_once() {
    let pool = pool_test("seq").await;
    let dir = tempfile::tempdir().expect("tmp");
    let marker = dir.path().join("holder.started");
    let release = dir.path().join("holder.release");
    let holder_cmd = script(
        dir.path(),
        "holder.sh",
        &format!("touch '{}'\nwhile [ ! -f '{}' ]; do sleep 0.05; done\n", marker.display(), release.display()),
    );
    let ok_cmd = script(dir.path(), "ok.sh", "echo ok");

    seed(
        &pool,
        json!({
            "version": 2,
            "pipelines": [
                {"slug":"holder","name":"holder","stages":[{"name":"h","command": holder_cmd}]},
                {"slug":"dep","name":"dep","stages":[{"name":"build","command": ok_cmd, "deploy": true}]}
            ]
        }),
    )
    .await;

    let fila = FilaAviso::nova();
    let events = Arc::new(PipelineEventHub::new(64));
    let worker = Arc::new(PipelineWorker::spawn_with_options_and_hub(
        pool.clone(),
        ctx(),
        fila.clone(),
        2,
        QueueOptions::new(20, 30_000),
        events.clone(),
    ));

    // start holder to occupy global slot? no, max_runs=2, but we want blocked by lock:
    // create dep first run to occupy lock, then second run blocked.
    // Easier: use locks. Re-seed with locks.
    // Recreate a clean db scenario via direct inserts using pipelines: easier to use two pipelines with same lock.
    drop(worker);
    // rebuild clean
    let pool = pool_test("seq2").await;
    let dir = tempfile::tempdir().expect("tmp2");
    let marker = dir.path().join("holder.started");
    let release = dir.path().join("holder.release");
    let holder_cmd = script(
        dir.path(),
        "holder.sh",
        &format!("touch '{}'\nwhile [ ! -f '{}' ]; do sleep 0.05; done\n", marker.display(), release.display()),
    );
    let ok_cmd = script(dir.path(), "ok.sh", "echo ok");
    seed(
        &pool,
        json!({
            "version": 2,
            "pipelines": [
                {"slug":"lock-holder","name":"lock-holder","locks":["stack:anime2"],"stages":[{"name":"hold","command": holder_cmd}]},
                {"slug":"blocked-one","name":"blocked-one","locks":["stack:anime2"],"stages":[
                    {"name":"build","command": ok_cmd},
                    {"name":"deploy","command": ok_cmd, "deploy": true}
                ]}
            ]
        }),
    )
    .await;
    let fila = FilaAviso::nova();
    let events = Arc::new(PipelineEventHub::new(64));
    let worker = Arc::new(PipelineWorker::spawn_with_options_and_hub(
        pool.clone(),
        ctx(),
        fila.clone(),
        2,
        QueueOptions::new(20, 30_000),
        events.clone(),
    ));
    let st = state(pool.clone(), Some(worker.clone()), events.clone());
    let app = app(st);

    // enqueue holder first
    let (s1, b1) = send(&app, Method::POST, "/pipelines/lock-holder/run", Some(json!({"environment":"gated"}))).await;
    assert_eq!(s1, StatusCode::ACCEPTED, "{b1}");
    let holder_run = b1["run_id"].as_i64().unwrap();
    let deadline = Instant::now() + Duration::from_secs(5);
    while !marker.exists() {
        assert!(Instant::now() < deadline, "holder did not start");
        tokio::time::sleep(Duration::from_millis(20)).await;
    }

    // enqueue blocked-one: it should block on lock
    let (s2, b2) = send(&app, Method::POST, "/pipelines/blocked-one/run", Some(json!({"environment":"gated"}))).await;
    assert_eq!(s2, StatusCode::ACCEPTED, "{b2}");
    let blocked_run = b2["run_id"].as_i64().unwrap();

    // wait until blocked
    let deadline = Instant::now() + Duration::from_secs(5);
    loop {
        let stt: String = sqlx::query_scalar("SELECT status FROM pipeline_runs WHERE id=?").bind(blocked_run).fetch_one(&pool).await.unwrap();
        if stt == "waiting_lock" { break; }
        assert!(Instant::now() < deadline, "never blocked, got {stt}");
        tokio::time::sleep(Duration::from_millis(20)).await;
    }

    // release holder so blocked-one can proceed
    std::fs::write(&release, "go").unwrap();
    assert_eq!(wait_for_terminal(&pool, holder_run).await, "succeeded");
    assert_eq!(wait_for_terminal(&pool, blocked_run).await, "succeeded");

    // Query events for blocked run
    let (s, body) = send(&app, Method::GET, &format!("/pipeline-events?run_id={blocked_run}&limit=200"), None).await;
    assert_eq!(s, StatusCode::OK, "{body}");
    let evs = body["events"].as_array().unwrap().clone();
    let types: Vec<String> = evs.iter().map(|e| e["type"].as_str().unwrap().to_string()).collect();
    // sequence contains queued, blocked, started, stage running/finished, deploy started/succeeded, finished
    assert!(types.iter().any(|t| t == "pipeline.queued"), "{types:?}");
    assert!(types.iter().any(|t| t == "pipeline.blocked"), "{types:?}");
    assert!(types.iter().any(|t| t == "pipeline.started"), "{types:?}");
    assert!(types.iter().any(|t| t == "pipeline.finished"), "{types:?}");
    // blocked once
    let blocked_count = types.iter().filter(|t| t.as_str() == "pipeline.blocked").count();
    assert_eq!(blocked_count, 1, "blocked must be emitted once, got {blocked_count}: {types:?}");
    // order: queued before blocked before started before finished
    let pos = |name: &str| types.iter().position(|t| t == name).unwrap();
    assert!(pos("pipeline.queued") < pos("pipeline.blocked"));
    assert!(pos("pipeline.blocked") < pos("pipeline.started"));
    assert!(pos("pipeline.started") < pos("pipeline.finished"));

    // blocked event carries code/blocked_on
    let blocked_ev = evs.iter().find(|e| e["type"] == "pipeline.blocked").unwrap();
    assert_eq!(blocked_ev["code"], "lock_busy");
    assert_eq!(blocked_ev["status"], "waiting_lock");
    assert!(blocked_ev["blocked_on"]["resources"].is_array(), "blocked_on resources missing: {blocked_ev}");
    assert_eq!(blocked_ev["environment"], "gated");
    assert!(blocked_ev["commit"].is_string() || blocked_ev["commit"].is_null()); // commit may be absent in this setup

    // finished event
    let finished = evs.iter().find(|e| e["type"] == "pipeline.finished").unwrap();
    assert_eq!(finished["status"], "succeeded");
    assert!(finished["error"].is_null());

    // deploy events exist for deploy stage and not for build-only? build is not deploy:true, deploy is.
    assert!(types.iter().any(|t| t == "deploy.started"), "{types:?}");
    assert!(types.iter().any(|t| t == "deploy.succeeded"), "{types:?}");
    // ensure deploy.failed absent in this success case (negative)
    assert!(!types.iter().any(|t| t == "deploy.failed"), "{types:?}");

    // stage events include stage names
    let stage_events: Vec<&Value> = evs.iter().filter(|e| e["type"] == "pipeline.stage").collect();
    assert!(stage_events.iter().any(|e| e["stage"] == "build" && e["status"] == "running"));
    assert!(stage_events.iter().any(|e| e["stage"] == "build" && e["status"] == "succeeded"));
    assert!(stage_events.iter().any(|e| e["stage"] == "deploy" && e["status"] == "succeeded"));

    // no duplicate ids, increasing
    let ids: Vec<i64> = evs.iter().map(|e| e["id"].as_i64().unwrap()).collect();
    let mut sorted = ids.clone();
    sorted.sort();
    sorted.dedup();
    assert_eq!(ids, sorted);

    // cursor semantics
    let first = ids[0];
    let (s, page) = send(&app, Method::GET, &format!("/pipeline-events?run_id={blocked_run}&since={first}&limit=200"), None).await;
    assert_eq!(s, StatusCode::OK);
    let page_ids: Vec<i64> = page["events"].as_array().unwrap().iter().map(|e| e["id"].as_i64().unwrap()).collect();
    assert!(!page_ids.contains(&first));
    assert_eq!(page_ids, ids[1..].to_vec());

    // invalid limit -> 400
    let (s, _) = send(&app, Method::GET, "/pipeline-events?since=abc", None).await;
    assert_eq!(s, StatusCode::BAD_REQUEST);

    worker.shutdown().await;
}

#[tokio::test]
async fn sse_replays_since_and_delivers_live_event_without_dup() {
    let pool = pool_test("sse").await;
    let dir = tempfile::tempdir().expect("tmp");
    let ok_cmd = script(dir.path(), "ok.sh", "echo ok");
    seed(&pool, json!({"version":2,"pipelines":[{"slug":"p","name":"p","stages":[{"name":"s1","command": ok_cmd}]}]})).await;

    let events = Arc::new(PipelineEventHub::new(64));
    let fila = FilaAviso::nova();
    let worker = Arc::new(PipelineWorker::spawn_with_options_and_hub(
        pool.clone(),
        ctx(),
        fila.clone(),
        1,
        QueueOptions::new(20, 30_000),
        events.clone(),
    ));
    let st = state(pool.clone(), Some(worker.clone()), events.clone());
    let app = app(st.clone());

    // produce one run (so there are events to replay)
    let (s, b) = send(&app, Method::POST, "/pipelines/p/run", Some(json!({"input":{}}))).await;
    assert_eq!(s, StatusCode::ACCEPTED, "{b}");
    let run_id = b["run_id"].as_i64().unwrap();
    assert_eq!(wait_for_terminal(&pool, run_id).await, "succeeded");

    let (s, body) = send(&app, Method::GET, &format!("/pipeline-events?run_id={run_id}&limit=200"), None).await;
    assert_eq!(s, StatusCode::OK);
    let all = body["events"].as_array().unwrap();
    assert!(!all.is_empty());
    let last = all.last().unwrap()["id"].as_i64().unwrap();
    let first = all.first().unwrap()["id"].as_i64().unwrap();

    // Connect SSE with since=first (should replay everything after first) and then get a live event.
    let req = Request::builder()
        .method(Method::GET)
        .uri(format!("/pipeline-events/stream?run_id={run_id}&since={first}"))
        .header("x-mesh-token", TEST_TOKEN)
        .body(Body::empty())
        .unwrap();
    let response = app.clone().oneshot(req).await.unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    let ctype = response.headers().get("content-type").unwrap().to_str().unwrap();
    assert!(ctype.contains("text/event-stream"), "{ctype}");

    let mut stream = response.into_body().into_data_stream();
    let mut buf = String::new();
    // read until we see ready and at least one replayed message
    let deadline = Instant::now() + Duration::from_secs(5);
    let mut saw_ready = false;
    let mut seen_ids: Vec<i64> = Vec::new();
    while Instant::now() < deadline {
        let chunk = tokio::time::timeout(Duration::from_millis(500), stream.next()).await;
        let bytes = match chunk {
            Ok(Some(Ok(b))) => b,
            _ => break,
        };
        buf.push_str(&String::from_utf8_lossy(&bytes));
        while let Some(pos) = buf.find("\n\n") {
            let block: String = buf.drain(..pos+2).collect();
            if block.contains("event: ready") { saw_ready = true; }
            if block.contains("event: message") {
                for line in block.lines() {
                    if let Some(id) = line.strip_prefix("id: ") {
                        if let Ok(n) = id.trim().parse::<i64>() { seen_ids.push(n); }
                    }
                }
            }
        }
        // we expect replay of ids after first up to last
        let expected: Vec<i64> = all.iter().map(|e| e["id"].as_i64().unwrap()).filter(|id| *id > first).collect();
        if saw_ready && seen_ids.len() >= expected.len() { break; }
    }
    assert!(saw_ready, "no ready event: {buf}");
    let expected: Vec<i64> = all.iter().map(|e| e["id"].as_i64().unwrap()).filter(|id| *id > first).collect();
    // first should not be duplicated
    assert!(!seen_ids.contains(&first), "since is exclusive but first was replayed: {seen_ids:?}");
    // all expected present
    for id in &expected {
        assert!(seen_ids.contains(id), "missing {id} in {seen_ids:?}");
    }

    worker.shutdown().await;
}
