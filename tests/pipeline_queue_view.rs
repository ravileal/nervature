//! CQ-7b — read-only `GET /pipeline-queue` (spec/53): thin aggregation of the existing queue
//! primitives (`list_pipelines`, non-terminal runs, `list_locks`) with no new queue logic.
//!
//! Covers the spec acceptance checks: CHK-2 populated shape, CHK-3 empty/negative (terminal runs
//! never appear), CHK-4 deterministic ordering and payload equality, CHK-5 the consumer contract
//! (`nrv pipeline queue` / MCP `pipelines.queue` read exactly these keys).

use axum::body::Body;
use axum::http::{Method, Request, StatusCode};
use axum::Router;
use chrono::Utc;
use serde_json::{json, Value};
use sqlx::SqlitePool;
use std::sync::Arc;
use tokio::sync::watch;
use tower::ServiceExt;

use nervature::api::AppState;
use nervature::cache::SubscriberCache;
use nervature::db;
use nervature::fila::FilaAviso;
use nervature::routes::PipelineConfig;
use nervature::stream::StreamHub;

const TEST_TOKEN: &str = "test-token";

async fn pool_test(name: &str) -> SqlitePool {
    let path = std::env::temp_dir().join(format!(
        "hub-pipeline-queue-view-{}-{}.db",
        name,
        std::process::id()
    ));
    let _ = std::fs::remove_file(&path);
    db::init(path.to_str().expect("path")).await.expect("db")
}

fn state(pool: SqlitePool) -> AppState {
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
        pipeline_worker: None,
        pipeline_events: std::sync::Arc::new(
            nervature::pipeline_events::PipelineEventHub::default(),
        ),
        nginx: None,
        config_path: std::path::PathBuf::new(),
        executor_scripts: std::path::PathBuf::new(),
        reload_lock: Arc::new(tokio::sync::Mutex::new(())),
    }
}

fn app(pool: SqlitePool) -> Router {
    nervature::api::router(state(pool))
}

async fn send(app: &Router, method: Method, uri: &str, token: Option<&str>) -> (StatusCode, Value) {
    let mut builder = Request::builder().method(method).uri(uri);
    if let Some(token) = token {
        builder = builder.header("x-mesh-token", token);
    }
    let response = app
        .clone()
        .oneshot(builder.body(Body::empty()).expect("request"))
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

async fn get_queue(app: &Router) -> (StatusCode, Value) {
    send(app, Method::GET, "/pipeline-queue", Some(TEST_TOKEN)).await
}

fn cfg(value: Value) -> PipelineConfig {
    serde_json::from_value(value).expect("pipeline config parses")
}

async fn store(pool: &SqlitePool, value: Value) -> i64 {
    db::pipelines::upsert_pipeline(pool, &cfg(value))
        .await
        .expect("upsert pipeline")
}

async fn pipeline_id(pool: &SqlitePool, slug: &str) -> i64 {
    sqlx::query_scalar("SELECT id FROM pipelines WHERE slug = ?")
        .bind(slug)
        .fetch_one(pool)
        .await
        .expect("pipeline id")
}

async fn set_status(pool: &SqlitePool, run_id: i64, status: &str) {
    sqlx::query("UPDATE pipeline_runs SET status = ? WHERE id = ?")
        .bind(status)
        .bind(run_id)
        .execute(pool)
        .await
        .expect("set status");
}

// ---------------------------------------------------------------------------------------------
// CHK-2: populated hub — pipelines with queue config, a non-terminal blocked run and live locks.
// ---------------------------------------------------------------------------------------------

#[tokio::test]
async fn populated_hub_returns_pipelines_runs_and_locks() {
    let pool = pool_test("view-populated").await;
    store(
        &pool,
        json!({
            "slug": "base-app", "name": "Base",
            "service": "base-svc", "stack": "base-stack",
            "stages": [{"name": "s", "command": "/bin/true"}]
        }),
    )
    .await;
    // Duplicated/whitespace lock entries prove the persisted config normalizes on read.
    store(
        &pool,
        json!({
            "slug": "queue-app", "name": "Queue App",
            "default_environment": "staging",
            "service": "app-svc", "stack": "app-stack",
            "locks": [" stack:app ", "stack:app", "deploy:app"],
            "depends_on": [{
                "pipeline": "base-app", "service": "base-svc",
                "health_url": "http://base/health", "health_timeout_ms": 5000
            }],
            "stages": [{"name": "s", "command": "/bin/true"}]
        }),
    )
    .await;
    let base_id = pipeline_id(&pool, "base-app").await;
    let app_id = pipeline_id(&pool, "queue-app").await;

    // Run 1: blocked on a lock, with reason + blocker JSON + pinned commit.
    let run1 = db::pipelines::create_run(
        &pool,
        app_id,
        "manual",
        "manual:view-blocked",
        None,
        Some("abc123"),
    )
    .await
    .expect("create run1");
    let blocked_on = json!({"resources": [{
        "resource": "deploy:app",
        "run_id": 999,
        "pipeline": "other",
        "expires_at": "2026-12-19T00:00:00.000000Z"
    }]});
    let reason = "lock 'deploy:app' held by run 999";
    db::pipeline_queue::set_run_waiting(
        &pool,
        run1.id,
        "waiting_lock",
        reason,
        Some(&blocked_on.to_string()),
    )
    .await
    .expect("set waiting")
    .is_some();

    // Run 2: running on the base pipeline and holding two locks.
    let run2 =
        db::pipelines::create_run(&pool, base_id, "manual", "manual:view-running", None, None)
            .await
            .expect("create run2");
    set_status(&pool, run2.id, "running").await;
    let now = db::now();
    let acquired = db::pipeline_queue::acquire_locks(
        &pool,
        run2.id,
        &["zz-deploy".to_string(), "aa-build".to_string()],
        600_000,
        &now,
    )
    .await
    .expect("acquire locks");
    assert!(
        matches!(acquired, db::pipeline_queue::LockAcquire::Acquired),
        "locks must be free: {acquired:?}"
    );

    // Run 3: terminal (cancelled) — must never appear in `runs` (negative assertion).
    let run3 = db::pipelines::create_run(
        &pool,
        base_id,
        "manual",
        "manual:view-cancelled",
        None,
        None,
    )
    .await
    .expect("create run3");
    set_status(&pool, run3.id, "cancelled").await;

    let router = app(pool.clone());
    let (status, body) = get_queue(&router).await;
    assert_eq!(status, StatusCode::OK, "body: {body}");

    // Read routes need no token (writes are the fail-closed ones).
    let (no_token_status, _) = send(&router, Method::GET, "/pipeline-queue", None).await;
    assert_eq!(
        no_token_status,
        StatusCode::OK,
        "read route must not require a token"
    );

    let pipelines = body["pipelines"].as_array().expect("pipelines array");
    assert_eq!(pipelines.len(), 2, "both declared pipelines listed: {body}");
    // Declaration order (id): base-app first.
    assert_eq!(pipelines[0]["slug"], "base-app");
    assert_eq!(pipelines[0]["service"], "base-svc");
    assert_eq!(pipelines[0]["stack"], "base-stack");
    assert_eq!(pipelines[0]["locks"], json!([]));
    assert_eq!(pipelines[0]["depends_on"], json!([]));
    assert_eq!(pipelines[1]["slug"], "queue-app");
    assert_eq!(pipelines[1]["service"], "app-svc");
    assert_eq!(pipelines[1]["stack"], "app-stack");
    assert_eq!(
        pipelines[1]["locks"],
        json!(["stack:app", "deploy:app"]),
        "locks must be normalized (trimmed, deduped, order kept)"
    );
    let deps = pipelines[1]["depends_on"]
        .as_array()
        .expect("depends_on array");
    assert_eq!(deps.len(), 1);
    assert_eq!(deps[0]["pipeline"], "base-app");
    assert_eq!(deps[0]["service"], "base-svc");
    assert_eq!(deps[0]["health_url"], "http://base/health");
    assert_eq!(deps[0]["health_timeout_ms"], 5000);

    let runs = body["runs"].as_array().expect("runs array");
    assert_eq!(runs.len(), 2, "only non-terminal runs, by id: {body}");
    assert!(
        runs.iter().all(|r| r["id"].as_i64() != Some(run3.id)),
        "cancelled run must not appear: {runs:?}"
    );
    assert_eq!(runs[0]["id"], run1.id);
    assert_eq!(runs[0]["pipeline"], "queue-app");
    assert_eq!(runs[0]["status"], "waiting_lock");
    assert_eq!(runs[0]["commit"], "abc123");
    assert_eq!(runs[0]["environment"], "staging");
    assert_eq!(runs[0]["waiting_reason"], reason);
    // blocked_on is the parsed persisted JSON, not a raw string.
    assert!(
        runs[0]["blocked_on"].is_object(),
        "blocked_on parsed: {runs:?}"
    );
    assert_eq!(
        runs[0]["blocked_on"]["resources"][0]["resource"],
        "deploy:app"
    );
    assert_eq!(runs[0]["blocked_on"]["resources"][0]["run_id"], 999);
    assert_eq!(runs[1]["id"], run2.id);
    assert_eq!(runs[1]["pipeline"], "base-app");
    assert_eq!(runs[1]["status"], "running");
    assert!(runs[1]["commit"].is_null());
    assert!(runs[1]["environment"].is_null());
    assert!(runs[1]["waiting_reason"].is_null());
    assert!(runs[1]["blocked_on"].is_null());
    // The persisted run `input` never leaks into the queue view (no secret payload).
    for run in runs {
        assert!(
            run.get("input").is_none(),
            "queue view must not expose input: {run}"
        );
    }

    let locks = body["locks"].as_array().expect("locks array");
    assert_eq!(locks.len(), 2, "both live locks listed: {body}");
    for (i, resource) in ["aa-build", "zz-deploy"].into_iter().enumerate() {
        assert_eq!(locks[i]["resource"], resource, "locks ordered by resource");
        assert_eq!(locks[i]["run_id"], run2.id);
        assert_eq!(locks[i]["pipeline"], "base-app");
        assert!(locks[i]["expires_at"]
            .as_str()
            .is_some_and(|s| !s.is_empty()));
        assert!(locks[i]["renewed_at"]
            .as_str()
            .is_some_and(|s| !s.is_empty()));
    }
}

// ---------------------------------------------------------------------------------------------
// CHK-3: empty/negative — no non-terminal runs and no locks still list the pipelines.
// ---------------------------------------------------------------------------------------------

#[tokio::test]
async fn terminal_only_hub_lists_pipelines_with_empty_runs_and_locks() {
    let pool = pool_test("view-empty").await;
    store(
        &pool,
        json!({"slug": "solo", "name": "Solo", "stages": [{"name": "s", "command": "/bin/true"}]}),
    )
    .await;
    let solo_id = pipeline_id(&pool, "solo").await;
    for (i, status) in ["succeeded", "failed", "cancelled"].into_iter().enumerate() {
        let run = db::pipelines::create_run(
            &pool,
            solo_id,
            "manual",
            &format!("manual:view-empty-{i}"),
            None,
            None,
        )
        .await
        .expect("create run");
        set_status(&pool, run.id, status).await;
    }

    let router = app(pool);
    let (status, body) = get_queue(&router).await;
    assert_eq!(status, StatusCode::OK, "body: {body}");
    let pipelines = body["pipelines"].as_array().expect("pipelines array");
    assert_eq!(pipelines.len(), 1, "pipelines still listed: {body}");
    assert_eq!(pipelines[0]["slug"], "solo");
    assert_eq!(body["runs"], json!([]), "no non-terminal runs: {body}");
    assert_eq!(body["locks"], json!([]), "no locks: {body}");
}

// ---------------------------------------------------------------------------------------------
// CHK-4: deterministic order (runs by id, locks by resource) and byte-stable payload.
// ---------------------------------------------------------------------------------------------

#[tokio::test]
async fn ordering_is_stable_and_repeat_calls_match() {
    let pool = pool_test("view-order").await;
    store(
        &pool,
        json!({"slug": "ord-a", "name": "A", "stages": [{"name": "s", "command": "/bin/true"}]}),
    )
    .await;
    store(
        &pool,
        json!({"slug": "ord-b", "name": "B", "stages": [{"name": "s", "command": "/bin/true"}]}),
    )
    .await;
    let a_id = pipeline_id(&pool, "ord-a").await;
    let b_id = pipeline_id(&pool, "ord-b").await;

    // Interleaved pipelines, created out of status order: ids must dominate.
    let run1 = db::pipelines::create_run(&pool, a_id, "manual", "manual:view-o1", None, None)
        .await
        .expect("run1");
    let run2 = db::pipelines::create_run(&pool, b_id, "manual", "manual:view-o2", None, None)
        .await
        .expect("run2");
    set_status(&pool, run2.id, "running").await;
    let run3 = db::pipelines::create_run(&pool, a_id, "manual", "manual:view-o3", None, None)
        .await
        .expect("run3");
    db::pipeline_queue::set_run_waiting(&pool, run3.id, "waiting_lock", "lock held", None)
        .await
        .expect("set waiting");

    // Locks inserted in reverse resource order.
    let now = db::now();
    db::pipeline_queue::acquire_locks(&pool, run2.id, &["zz-res".to_string()], 600_000, &now)
        .await
        .expect("lock zz");
    db::pipeline_queue::acquire_locks(&pool, run2.id, &["aa-res".to_string()], 600_000, &now)
        .await
        .expect("lock aa");

    let router = app(pool);
    let (_, first) = get_queue(&router).await;
    let (_, second) = get_queue(&router).await;
    assert_eq!(
        first, second,
        "two identical calls must produce the same payload"
    );

    let runs = first["runs"].as_array().expect("runs array");
    let ids: Vec<i64> = runs
        .iter()
        .map(|r| r["id"].as_i64().expect("run id"))
        .collect();
    assert_eq!(
        ids,
        vec![run1.id, run2.id, run3.id],
        "runs ordered by id across pipelines: {runs:?}"
    );
    let locks = first["locks"].as_array().expect("locks array");
    let resources: Vec<&str> = locks
        .iter()
        .map(|l| l["resource"].as_str().expect("resource"))
        .collect();
    assert_eq!(
        resources,
        vec!["aa-res", "zz-res"],
        "locks ordered by resource"
    );
}

// ---------------------------------------------------------------------------------------------
// CHK-5: consumer contract — the exact accessors `nrv pipeline queue` (queue_report) uses.
// ---------------------------------------------------------------------------------------------

/// Mirror of the CLI's `json_str`: trimmed non-empty string or absent.
fn json_str<'a>(obj: &'a serde_json::Map<String, Value>, key: &str) -> Option<&'a str> {
    obj.get(key)
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|text| !text.is_empty())
}

#[tokio::test]
async fn payload_matches_cli_consumer_accessors() {
    let pool = pool_test("view-contract").await;
    store(
        &pool,
        json!({
            "slug": "dep-base", "name": "Base",
            "service": "base-svc", "stack": "base-stack",
            "stages": [{"name": "s", "command": "/bin/true"}]
        }),
    )
    .await;
    store(
        &pool,
        json!({
            "slug": "dep-app", "name": "App",
            "service": "app-svc", "stack": "app-stack",
            "locks": ["deploy:app"],
            "depends_on": [{"pipeline": "dep-base"}],
            "stages": [{"name": "s", "command": "/bin/true"}]
        }),
    )
    .await;
    let base_id = pipeline_id(&pool, "dep-base").await;
    let app_id = pipeline_id(&pool, "dep-app").await;
    let run1 = db::pipelines::create_run(&pool, app_id, "manual", "manual:view-c1", None, None)
        .await
        .expect("run1");
    db::pipeline_queue::set_run_waiting(
        &pool,
        run1.id,
        "waiting_dependencies",
        "dependency 'dep-base' has no finished run",
        None,
    )
    .await
    .expect("set waiting");
    let run2 = db::pipelines::create_run(&pool, base_id, "manual", "manual:view-c2", None, None)
        .await
        .expect("run2");
    set_status(&pool, run2.id, "running").await;
    let now = db::now();
    db::pipeline_queue::acquire_locks(&pool, run2.id, &["deploy:base".to_string()], 600_000, &now)
        .await
        .expect("lock");

    let router = app(pool);
    let (status, body) = get_queue(&router).await;
    assert_eq!(status, StatusCode::OK, "body: {body}");

    // queue_report requires the three top-level arrays.
    let obj = body.as_object().expect("object");
    let pipelines = obj
        .get("pipelines")
        .and_then(Value::as_array)
        .expect("pipelines");
    let runs = obj.get("runs").and_then(Value::as_array).expect("runs");
    let locks = obj.get("locks").and_then(Value::as_array).expect("locks");
    assert!(!pipelines.is_empty() && !runs.is_empty() && !locks.is_empty());

    // Per pipeline: slug/service/stack readable, locks string array, depends_on items with a
    // non-empty `pipeline` string (the CLI joins exactly those).
    for pipeline in pipelines {
        let pipeline = pipeline.as_object().expect("pipeline object");
        assert!(
            json_str(pipeline, "slug").is_some(),
            "slug missing: {pipeline:?}"
        );
        assert!(
            pipeline.get("service").is_some(),
            "service key missing: {pipeline:?}"
        );
        assert!(
            pipeline.get("stack").is_some(),
            "stack key missing: {pipeline:?}"
        );
        let locks = pipeline
            .get("locks")
            .and_then(Value::as_array)
            .expect("locks array");
        assert!(
            locks.iter().all(Value::is_string),
            "locks must be strings: {locks:?}"
        );
        let depends_on = pipeline
            .get("depends_on")
            .and_then(Value::as_array)
            .expect("depends_on");
        for dep in depends_on {
            let dep = dep.as_object().expect("dependency object");
            assert!(
                json_str(dep, "pipeline").is_some(),
                "depends_on item needs a non-empty pipeline: {dep:?}"
            );
        }
    }

    // Per run: numeric id + string pipeline/status; the optional keys exist (nullable is fine).
    for run in runs {
        let run = run.as_object().expect("run object");
        assert!(
            run.get("id").and_then(Value::as_i64).is_some(),
            "run id must be numeric: {run:?}"
        );
        assert!(
            json_str(run, "pipeline").is_some(),
            "pipeline missing: {run:?}"
        );
        assert!(json_str(run, "status").is_some(), "status missing: {run:?}");
        for key in ["commit", "environment", "waiting_reason", "blocked_on"] {
            assert!(run.get(key).is_some(), "run key `{key}` missing: {run:?}");
        }
    }

    // Per lock: string resource/pipeline/expires_at/renewed_at + numeric run_id.
    for lock in locks {
        let lock = lock.as_object().expect("lock object");
        for key in ["resource", "pipeline", "expires_at", "renewed_at"] {
            assert!(
                json_str(lock, key).is_some(),
                "lock {key} missing: {lock:?}"
            );
        }
        assert!(
            lock.get("run_id").and_then(Value::as_i64).is_some(),
            "lock run_id must be numeric: {lock:?}"
        );
    }
}
