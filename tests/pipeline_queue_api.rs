//! Task 2 — queue config validation on `POST /pipelines/{slug}/run`, run-detail fields and
//! `/status` counters for the new queue statuses.

use axum::body::Body;
use axum::http::{Method, Request, StatusCode};
use axum::Router;
use chrono::Utc;
use serde_json::{json, Value};
use sqlx::SqlitePool;
use std::os::unix::fs::PermissionsExt;
use std::path::Path;
use std::sync::Arc;
use tokio::sync::watch;
use tower::ServiceExt;

use nervature::api::AppState;
use nervature::cache::SubscriberCache;
use nervature::db;
use nervature::destinations::{DeliveryContext, Executor, ExecutorConfig};
use nervature::fila::FilaAviso;
use nervature::pipelines::PipelineWorker;
use nervature::provision;
use nervature::routes::{EventsConfig, PipelineConfig};
use nervature::stream::StreamHub;

const TEST_TOKEN: &str = "test-token";

async fn pool_test(name: &str) -> SqlitePool {
    let path = std::env::temp_dir().join(format!(
        "hub-pipeline-queue-api-{}-{}.db",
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
            timeout_ms: 5_000,
            env: Vec::new(),
            peer_routes: String::new(),
            scripts: String::new(),
            bootstrap_dir: String::new(),
            stack_dir: String::new(),
            writable_root: String::new(),
            run_timeout_max_ms: 5_000,
            limits: Arc::new(std::sync::RwLock::new(
                nervature::destinations::ExecutorLimits::default(),
            )),
        },
        stream: StreamHub::new(),
        group: None,
    })
}

/// Loop already stopped: `request` enqueues but no background task claims the run.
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
    let response = app
        .clone()
        .oneshot(builder.body(body).expect("request"))
        .await
        .expect("response");
    let status = response.status();
    let bytes = axum::body::to_bytes(response.into_body(), usize::MAX)
        .await
        .expect("body");
    let value = if bytes.is_empty() {
        Value::Null
    } else {
        serde_json::from_slice(&bytes).unwrap_or_else(|e| {
            panic!(
                "body of {uri} is not JSON ({e}): {:?}",
                String::from_utf8_lossy(&bytes)
            )
        })
    };
    (status, value)
}

fn cfg(value: Value) -> PipelineConfig {
    serde_json::from_value(value).expect("pipeline config parses")
}

async fn store(pool: &SqlitePool, value: Value) -> i64 {
    db::pipelines::upsert_pipeline(pool, &cfg(value))
        .await
        .expect("upsert pipeline")
}

fn script(dir: &Path, name: &str, body: &str) -> String {
    let path = dir.join(name);
    std::fs::write(&path, format!("#!/bin/sh\n{body}\n")).expect("write script");
    let mut perms = std::fs::metadata(&path).expect("metadata").permissions();
    perms.set_mode(0o755);
    std::fs::set_permissions(&path, perms).expect("chmod");
    path.to_str().expect("utf8 path").to_string()
}

// ---------------------------------------------------------------------------------------------
// CHK-4: validation on POST /pipelines/{slug}/run
// ---------------------------------------------------------------------------------------------

#[tokio::test]
async fn missing_dependency_returns_400_naming_slug() {
    let pool = pool_test("chk4-missing").await;
    store(
        &pool,
        json!({
            "slug": "queue-app", "name": "Queue App",
            "depends_on": [{"pipeline": "ghost"}],
            "stages": [{"name": "s", "command": "/bin/true"}]
        }),
    )
    .await;
    let router = app(pool.clone(), Some(inert_worker(&pool)));
    let (status, body) = send(
        &router,
        Method::POST,
        "/pipelines/queue-app/run",
        Some(json!({})),
    )
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST, "body: {body}");
    let err = body["error"].as_str().expect("named error");
    assert!(err.contains("dependency_missing"), "error: {err}");
    assert!(err.contains("ghost"), "error must cite the missing slug: {err}");
    let runs: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM pipeline_runs")
        .fetch_one(&pool)
        .await
        .expect("count");
    assert_eq!(runs, 0, "rejected request must not enqueue a run");
}

#[tokio::test]
async fn disabled_dependency_returns_400_naming_slug() {
    let pool = pool_test("chk4-disabled").await;
    store(
        &pool,
        json!({"slug": "off-base", "name": "Off", "stages": [{"name": "s", "command": "/bin/true"}]}),
    )
    .await;
    store(
        &pool,
        json!({
            "slug": "dep-app", "name": "App",
            "depends_on": [{"pipeline": "off-base"}],
            "stages": [{"name": "s", "command": "/bin/true"}]
        }),
    )
    .await;
    let off_id: i64 = sqlx::query_scalar("SELECT id FROM pipelines WHERE slug = 'off-base'")
        .fetch_one(&pool)
        .await
        .expect("id");
    assert!(db::pipelines::disable_pipeline(&pool, off_id)
        .await
        .expect("disable"));
    let router = app(pool.clone(), Some(inert_worker(&pool)));
    let (status, body) = send(&router, Method::POST, "/pipelines/dep-app/run", None).await;
    assert_eq!(status, StatusCode::BAD_REQUEST, "body: {body}");
    let err = body["error"].as_str().expect("named error");
    assert!(err.contains("dependency_missing"), "error: {err}");
    assert!(err.contains("off-base"), "error must cite the disabled slug: {err}");
    let runs: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM pipeline_runs")
        .fetch_one(&pool)
        .await
        .expect("count");
    assert_eq!(runs, 0);
}

#[tokio::test]
async fn dependency_cycle_returns_400_naming_the_path() {
    let pool = pool_test("chk4-cycle").await;
    store(
        &pool,
        json!({
            "slug": "cyc-a", "name": "A",
            "depends_on": [{"pipeline": "cyc-b"}],
            "stages": [{"name": "s", "command": "/bin/true"}]
        }),
    )
    .await;
    store(
        &pool,
        json!({
            "slug": "cyc-b", "name": "B",
            "depends_on": [{"pipeline": "cyc-a"}],
            "stages": [{"name": "s", "command": "/bin/true"}]
        }),
    )
    .await;
    let router = app(pool.clone(), Some(inert_worker(&pool)));
    let (status, body) = send(&router, Method::POST, "/pipelines/cyc-a/run", None).await;
    assert_eq!(status, StatusCode::BAD_REQUEST, "body: {body}");
    let err = body["error"].as_str().expect("named error");
    assert!(err.contains("dependency_cycle"), "error: {err}");
    assert!(
        err.contains("cyc-a") && err.contains("cyc-b") && err.contains("->"),
        "error must cite the cycle path: {err}"
    );
    let runs: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM pipeline_runs")
        .fetch_one(&pool)
        .await
        .expect("count");
    assert_eq!(runs, 0);
}

#[tokio::test]
async fn valid_dependency_graph_is_accepted_with_202() {
    let pool = pool_test("chk4-valid").await;
    store(
        &pool,
        json!({"slug": "ok-base", "name": "Base", "stages": [{"name": "s", "command": "/bin/true"}]}),
    )
    .await;
    store(
        &pool,
        json!({
            "slug": "ok-app", "name": "App",
            "depends_on": [{"pipeline": "ok-base", "service": "hub"}],
            "locks": ["stack:ok"],
            "stages": [{"name": "s", "command": "/bin/true"}]
        }),
    )
    .await;
    let router = app(pool.clone(), Some(inert_worker(&pool)));
    let (status, body) = send(
        &router,
        Method::POST,
        "/pipelines/ok-app/run",
        Some(json!({"environment": "staging"})),
    )
    .await;
    assert_eq!(status, StatusCode::ACCEPTED, "body: {body}");
    let run_id = body["run_id"].as_i64().expect("run id");
    let row = db::pipelines::get_run_detail(&pool, run_id)
        .await
        .expect("detail")
        .expect("run exists");
    assert_eq!(row.run.status, "queued");
    assert_eq!(row.run.environment.as_deref(), Some("staging"));
}

#[tokio::test]
async fn provision_rejects_invalid_graph_without_breaking_boot() {
    let pool = pool_test("chk4-provision").await;
    let valid: EventsConfig = serde_json::from_value(json!({
        "topics": {},
        "pipelines": [
            {"slug": "pv-base", "name": "Base", "stages": [{"name": "s", "command": "/bin/true"}]},
            {"slug": "pv-app", "name": "App",
             "depends_on": [{"pipeline": "pv-base"}],
             "stages": [{"name": "s", "command": "/bin/true"}]}
        ]
    }))
    .expect("valid config");
    provision::aplicar(&pool, &valid, false, false)
        .await
        .expect("valid seed");
    let before = db::pipelines::get_pipeline(&pool, "pv-app")
        .await
        .expect("read")
        .expect("stored");

    let invalid: EventsConfig = serde_json::from_value(json!({
        "topics": {},
        "pipelines": [
            {"slug": "pv-app", "name": "App changed",
             "depends_on": [{"pipeline": "pv-ghost"}],
             "stages": [{"name": "s", "command": "/bin/true"}]},
            {"slug": "pv-new", "name": "New", "stages": [{"name": "s", "command": "/bin/true"}]}
        ]
    }))
    .expect("invalid config parses");
    // Must not fail the boot: error is named, invalid config rejected, stored rows untouched.
    provision::aplicar(&pool, &invalid, false, false)
        .await
        .expect("boot survives invalid dependency graph");
    let after = db::pipelines::get_pipeline(&pool, "pv-app")
        .await
        .expect("read")
        .expect("still stored");
    assert_eq!(after.name, before.name, "invalid config must not overwrite");
    assert_eq!(after.queue.depends_on, before.queue.depends_on);
    assert_eq!(after.enabled, 1);
    assert!(
        db::pipelines::get_pipeline(&pool, "pv-ghost")
            .await
            .expect("read")
            .is_none()
    );
    assert!(
        db::pipelines::get_pipeline(&pool, "pv-new")
            .await
            .expect("read")
            .is_none(),
        "rejected config must not persist new pipelines"
    );
}

// ---------------------------------------------------------------------------------------------
// CHK-6: run detail fields
// ---------------------------------------------------------------------------------------------

#[tokio::test]
async fn run_detail_exposes_queue_fields_and_preserves_existing() {
    let pool = pool_test("chk6-detail").await;
    let dir = tempfile::tempdir().expect("tempdir");
    let cmd = script(dir.path(), "noop.sh", "echo ok");
    store(
        &pool,
        json!({
            "slug": "env-p", "name": "Env P", "default_environment": "prod",
            "stages": [{"name": "noop", "command": cmd}]
        }),
    )
    .await;
    let router = app(pool.clone(), Some(inert_worker(&pool)));

    // Explicit input environment wins.
    let (status, body) = send(
        &router,
        Method::POST,
        "/pipelines/env-p/run",
        Some(json!({"environment": "staging"})),
    )
    .await;
    assert_eq!(status, StatusCode::ACCEPTED, "body: {body}");
    let run1 = body["run_id"].as_i64().expect("run1");
    let (status, body) = send(
        &router,
        Method::GET,
        &format!("/pipeline-runs/{run1}"),
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    let run = &body["run"];
    for key in [
        "id",
        "pipeline_slug",
        "trigger",
        "trigger_key",
        "status",
        "input",
        "error",
        "created_at",
        "started_at",
        "finished_at",
        "commit",
        "environment",
        "waiting_reason",
        "blocked_on",
        "cancel_requested",
    ] {
        assert!(run.get(key).is_some(), "run detail must expose `{key}`: {run}");
    }
    assert_eq!(run["status"], "queued");
    assert_eq!(run["environment"], "staging");
    assert!(run["commit"].is_null());
    assert!(run["waiting_reason"].is_null());
    assert!(run["blocked_on"].is_null());
    assert_eq!(run["cancel_requested"], false);
    assert!(body.get("steps").is_some(), "steps preserved");

    // No input environment: pipeline default_environment applies.
    let (status, body) = send(&router, Method::POST, "/pipelines/env-p/run", None).await;
    assert_eq!(status, StatusCode::ACCEPTED, "body: {body}");
    let run2 = body["run_id"].as_i64().expect("run2");
    let (_, detail) = send(&router, Method::GET, &format!("/pipeline-runs/{run2}"), None).await;
    assert_eq!(detail["run"]["environment"], "prod");

    // Waiting fields exposed as named JSON; cancelled flag/commit reflected too.
    let blocked_on = json!({"dependencies": [{"pipeline": "other", "reason": "no finished run"}]});
    assert!(db::pipeline_queue::set_run_waiting(
        &pool,
        run2,
        "waiting_dependencies",
        "dependency 'other' has no finished run",
        Some(&blocked_on.to_string()),
    )
    .await
    .expect("set waiting")
    .is_some());
    sqlx::query("UPDATE pipeline_runs SET \"commit\" = 'abc123', cancel_requested = 1 WHERE id = ?")
        .bind(run2)
        .execute(&pool)
        .await
        .expect("update run");
    let (_, detail) = send(&router, Method::GET, &format!("/pipeline-runs/{run2}"), None).await;
    assert_eq!(detail["run"]["status"], "waiting_dependencies");
    assert_eq!(
        detail["run"]["waiting_reason"],
        "dependency 'other' has no finished run"
    );
    assert_eq!(detail["run"]["blocked_on"]["dependencies"][0]["pipeline"], "other");
    assert_eq!(detail["run"]["commit"], "abc123");
    assert_eq!(detail["run"]["cancel_requested"], true);

    // The runs list carries the same shape.
    let (status, list) = send(&router, Method::GET, "/pipelines/env-p/runs", None).await;
    assert_eq!(status, StatusCode::OK);
    let listed = list
        .as_array()
        .expect("array")
        .iter()
        .find(|r| r["id"] == run2)
        .expect("run2 listed");
    assert_eq!(listed["environment"], "prod");
    assert_eq!(listed["waiting_reason"], "dependency 'other' has no finished run");
    assert_eq!(listed["blocked_on"]["dependencies"][0]["pipeline"], "other");
    assert_eq!(listed["cancel_requested"], true);
    assert_eq!(listed["commit"], "abc123");
}

// ---------------------------------------------------------------------------------------------
// CHK-7: /status counters
// ---------------------------------------------------------------------------------------------

#[tokio::test]
async fn status_counts_new_queue_statuses_without_changing_existing() {
    let pool = pool_test("chk7-status").await;
    store(
        &pool,
        json!({"slug": "st-p", "name": "Status P", "stages": [{"name": "s", "command": "/bin/true"}]}),
    )
    .await;
    let pipeline_id: i64 = sqlx::query_scalar("SELECT id FROM pipelines WHERE slug = 'st-p'")
        .fetch_one(&pool)
        .await
        .expect("id");
    let statuses = [
        "queued",
        "running",
        "waiting",
        "succeeded",
        "failed",
        "interrupted",
        "waiting_dependencies",
        "waiting_dependencies",
        "waiting_lock",
        "cancelled",
    ];
    let mut first = true;
    for (i, status) in statuses.iter().enumerate() {
        let run = db::pipelines::create_run(
            &pool,
            pipeline_id,
            "manual",
            &format!("manual:st-{i}"),
            None,
            None,
        )
        .await
        .expect("create run");
        // Only one run can be `running` under the partial unique index: update one at a time.
        sqlx::query("UPDATE pipeline_runs SET status = ? WHERE id = ?")
            .bind(*status)
            .bind(run.id)
            .execute(&pool)
            .await
            .expect("set status");
        first = false;
    }
    assert!(!first);
    let client = nervature::dashboard::probe_client().expect("client");
    let body = nervature::dashboard::status(&pool, &client, Utc::now(), "test")
        .await
        .expect("status");
    for key in ["hub", "stats", "topics", "activities", "activity_runs", "pipelines", "anchors"] {
        assert!(body.get(key).is_some(), "/status key `{key}` preserved");
    }
    let counts = &body["pipelines"];
    for status in [
        "running",
        "queued",
        "waiting",
        "succeeded",
        "failed",
        "interrupted",
        "waiting_dependencies",
        "waiting_lock",
        "cancelled",
    ] {
        assert!(counts.get(status).is_some(), "pipelines.{status} present: {counts}");
    }
    assert_eq!(counts["running"], 1);
    assert_eq!(counts["queued"], 1);
    assert_eq!(counts["waiting"], 1);
    assert_eq!(counts["succeeded"], 1);
    assert_eq!(counts["failed"], 1);
    assert_eq!(counts["interrupted"], 1);
    assert_eq!(counts["waiting_dependencies"], 2);
    assert_eq!(counts["waiting_lock"], 1);
    assert_eq!(counts["cancelled"], 1);
}
