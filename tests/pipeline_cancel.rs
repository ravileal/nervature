//! Task 3 — cancel a running run: process group killed, step/run cancelled, next stage not executed,
//! locks released. Also covers the local script+child case (CHK-3).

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
        "hub-pipeline-cancel-{}-{}.db",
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
            timeout_ms: 30_000,
            env: Vec::new(),
            peer_routes: String::new(),
            scripts: String::new(),
            bootstrap_dir: String::new(),
            stack_dir: String::new(),
            writable_root: String::new(),
            run_timeout_max_ms: 30_000,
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

fn pid_alive(pid: i64) -> bool {
    if pid <= 0 { return false; }
    std::path::Path::new(&format!("/proc/{pid}")).exists()
}

#[tokio::test]
async fn cancel_running_script_kills_child_and_skips_next_stage_and_releases_locks() {
    let pool = pool_test("running-kill").await;
    let dir = tempfile::tempdir().expect("dir");
    let pidfile = dir.path().join("child.pid");
    let marker_next = dir.path().join("next-ran.txt");
    // Script spawns a child that records its own PID and sleeps; parent also sleeps.
    let long = script(
        dir.path(),
        "long.sh",
        &format!(
            "(sleep 60 & echo $! > {pid}; wait) & echo $! > {ppid}; sleep 60",
            pid = pidfile.display(),
            ppid = dir.path().join("parent.pid").display(),
        ),
    );
    let next = script(
        dir.path(),
        "next.sh",
        &format!("echo ran > {}", marker_next.display()),
    );

    seed(
        &pool,
        json!({
            "version": 1,
            "pipelines": [{
                "slug": "p", "name": "P",
                "stages": [
                    {"name":"long","command": long, "timeout_ms": 60000},
                    {"name":"next","command": next, "timeout_ms": 5000}
                ],
                "locks": ["stack:anime2"]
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

    let (s, b) = send(&app, Method::POST, "/pipelines/p/run", Some(json!({"input":{}}))).await;
    assert_eq!(s, StatusCode::ACCEPTED);
    let run_id = b["run_id"].as_i64().expect("run_id");

    // BEFORE: run starts running, no next stage, lock held.
    wait_for!("running", status_of(&pool, run_id).await == "running");
    wait_for!("child pid file", pidfile.exists());
    let child_pid: i64 = std::fs::read_to_string(&pidfile).expect("pid").trim().parse().expect("num");
    let parent_pid: i64 = std::fs::read_to_string(dir.path().join("parent.pid")).expect("ppid").trim().parse().expect("num");
    assert!(pid_alive(child_pid), "child must be alive before cancel");
    assert!(pid_alive(parent_pid), "parent must be alive before cancel");
    let lock_count_before: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM pipeline_run_locks WHERE run_id = ?")
        .bind(run_id).fetch_one(&pool).await.expect("locks");
    assert_eq!(lock_count_before, 1, "lock must be held while running");

    // DURING: cancel.
    let (sc, bc) = send(&app, Method::POST, &format!("/pipeline-runs/{run_id}/cancel"), None).await;
    assert_eq!(sc, StatusCode::ACCEPTED, "cancel: {bc}");
    assert_eq!(bc["cancel_requested"], true);

    // AFTER: run cancelled quickly, process group dead, next stage not executed, locks released.
    wait_for!("cancelled", status_of(&pool, run_id).await == "cancelled");

    let deadline = Instant::now() + Duration::from_secs(5);
    loop {
        if !pid_alive(child_pid) && !pid_alive(parent_pid) { break; }
        assert!(Instant::now() < deadline, "child/parent still alive after cancel: child={child_pid} parent={parent_pid}");
        tokio::time::sleep(Duration::from_millis(30)).await;
    }
    assert!(!pid_alive(child_pid), "child process must be killed");
    assert!(!pid_alive(parent_pid), "parent process must be killed");

    let row: (String, Option<String>, Option<String>, Option<String>) =
        sqlx::query_as("SELECT status, error, finished_at, cancelled_at FROM pipeline_runs WHERE id = ?")
            .bind(run_id).fetch_one(&pool).await.expect("row");
    assert_eq!(row.0, "cancelled");
    assert!(row.1.is_none(), "cancel must not set generic failure error: {:?}", row.1);
    assert!(row.2.is_some(), "finished_at set");
    assert!(row.3.is_some(), "cancelled_at set");

    let steps: Vec<(String, String)> = sqlx::query_as(
        "SELECT name, status FROM pipeline_steps WHERE run_id = ? ORDER BY idx"
    ).bind(run_id).fetch_all(&pool).await.expect("steps");
    assert_eq!(steps.len(), 1, "only first step should exist, next not created: {steps:?}");
    assert_eq!(steps[0].0, "long");
    assert_eq!(steps[0].1, "cancelled", "current step must be cancelled: {steps:?}");

    tokio::time::sleep(Duration::from_millis(300)).await;
    assert!(!marker_next.exists(), "next stage must not execute after cancel");

    let lock_count_after: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM pipeline_run_locks WHERE run_id = ?")
        .bind(run_id).fetch_one(&pool).await.expect("locks after");
    assert_eq!(lock_count_after, 0, "locks must be released after cancel");

    worker.shutdown().await;
}

#[tokio::test]
async fn cancel_docker_run_kills_and_removes_container_id_from_mock_api() {
    use axum::extract::State as AxState;
    use axum::response::IntoResponse;
    use axum::routing::any;
    use nervature::destinations::{command, Executor, ExecutorConfig};
    use bollard::Docker;
    use std::sync::Mutex as StdMutex;

    // Mock Docker API: record (method, uri) and return canned responses.
    let recorded: Arc<StdMutex<Vec<(String, String)>>> = Arc::new(StdMutex::new(Vec::new()));
    let app = Router::new().fallback(any(
        |AxState(rec): AxState<Arc<StdMutex<Vec<(String, String)>>>>,
         req: Request<Body>| async move {
            let method = req.method().to_string();
            let uri = req.uri().path_and_query().map(|p| p.as_str().to_string()).unwrap_or_else(|| req.uri().path().to_string());
            rec.lock().unwrap().push((method.clone(), uri.clone()));

            // create container
            if method == "POST" && uri.contains("/containers/create") {
                return (
                    StatusCode::CREATED,
                    [("content-type", "application/json")],
                    r#"{"Id":"mock-cid-123","Warnings":[]}"#.to_string(),
                )
                    .into_response();
            }
            // start container
            if method == "POST" && uri.ends_with("/start") {
                return (StatusCode::NO_CONTENT, String::new()).into_response();
            }
            // wait container: block until client drops/cancel happens
            if method == "POST" && uri.contains("/wait") {
                tokio::time::sleep(Duration::from_secs(60)).await;
                return (
                    StatusCode::OK,
                    [("content-type", "application/json")],
                    r#"{"StatusCode":0}"#.to_string(),
                )
                    .into_response();
            }
            // logs (follow or read)
            if method == "GET" && uri.contains("/logs") {
                return (StatusCode::OK, String::new()).into_response();
            }
            // kill container
            if method == "POST" && uri.contains("/kill") {
                return (StatusCode::NO_CONTENT, String::new()).into_response();
            }
            // remove container
            if method == "DELETE" && uri.contains("/containers/mock-cid-123") {
                return (StatusCode::NO_CONTENT, String::new()).into_response();
            }
            // ping / version / other
            if uri.contains("/_ping") {
                return (StatusCode::OK, "OK".to_string()).into_response();
            }
            if uri.contains("/version") {
                return (
                    StatusCode::OK,
                    [("content-type", "application/json")],
                    r#"{"ApiVersion":"1.47","Version":"mock"}"#.to_string(),
                )
                    .into_response();
            }
            (StatusCode::OK, String::new()).into_response()
        },
    ))
    .with_state(recorded.clone());

    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.expect("bind");
    let addr = listener.local_addr().expect("addr");
    let server = tokio::spawn(async move {
        axum::serve(listener, app).await.expect("serve");
    });

    let docker = Docker::connect_with_http(
        &format!("http://{addr}"),
        4,
        bollard::API_DEFAULT_VERSION,
    )
    .expect("docker http client");

    let config = ExecutorConfig {
        socket: String::new(),
        image: "mock-image:latest".to_string(),
        network: String::new(),
        timeout_ms: 30_000,
        env: Vec::new(),
        peer_routes: String::new(),
        scripts: String::new(),
        bootstrap_dir: String::new(),
        stack_dir: String::new(),
        writable_root: String::new(),
        run_timeout_max_ms: 30_000,
        limits: Arc::new(std::sync::RwLock::new(
            nervature::destinations::ExecutorLimits::default(),
        )),
    };

    let (tx, rx) = tokio::sync::watch::channel(false);
    let cancel_rx = rx.clone();

    let docker_for_exec = docker.clone();
    let handle = tokio::spawn(async move {
        command::execute_with_access_redacted_cancellable(
            &Executor::Docker(docker_for_exec),
            &config,
            "echo hi",
            &[],
            Duration::from_secs(30),
            command::Capture::default(),
            false,
            None,
            &[],
            None,
            Some(cancel_rx),
        )
        .await
    });

    // Wait until the mock saw the wait call (container started and is being waited on).
    let deadline = Instant::now() + Duration::from_secs(5);
    loop {
        let seen_wait = recorded.lock().unwrap().iter().any(|(m, u)| m == "POST" && u.contains("/wait"));
        if seen_wait {
            break;
        }
        assert!(Instant::now() < deadline, "mock never saw container wait call");
        tokio::time::sleep(Duration::from_millis(20)).await;
    }

    // DURING: trigger cancel while docker wait is in-flight.
    tx.send(true).expect("send cancel");

    let run = tokio::time::timeout(Duration::from_secs(5), handle)
        .await
        .expect("executor should return after cancel")
        .expect("join");

    // AFTER: run reports cancelled, and mock recorded kill+remove for the created container id.
    assert!(run.timed_out == false, "cancel is not timeout: {run:?}");
    assert_eq!(run.error.as_deref(), Some("cancelled"), "run: {run:?}");
    assert_eq!(run.detail, "cancelled", "run: {run:?}");

    let rec = recorded.lock().unwrap().clone();
    let kill_calls: Vec<_> = rec
        .iter()
        .filter(|(m, u)| m == "POST" && u.contains("/containers/mock-cid-123/kill"))
        .collect();
    let remove_calls: Vec<_> = rec
        .iter()
        .filter(|(m, u)| m == "DELETE" && u.contains("/containers/mock-cid-123"))
        .collect();

    assert!(
        !kill_calls.is_empty(),
        "expected kill call for mock-cid-123, recorded: {rec:?}"
    );
    assert!(
        kill_calls.iter().any(|(_, u)| u.contains("signal=SIGKILL")),
        "kill must use SIGKILL, recorded kill calls: {kill_calls:?}"
    );
    assert!(
        !remove_calls.is_empty(),
        "expected remove call for mock-cid-123, recorded: {rec:?}"
    );
    assert!(
        remove_calls.iter().any(|(_, u)| u.contains("force=1") || u.contains("force=true")),
        "remove must be forced, recorded remove calls: {remove_calls:?}"
    );

    // Sanity: create/start happened before kill/remove for same id.
    let create_idx = rec.iter().position(|(m, u)| m == "POST" && u.contains("/containers/create"));
    let kill_idx = rec.iter().position(|(m, u)| m == "POST" && u.contains("/containers/mock-cid-123/kill"));
    let remove_idx = rec.iter().position(|(m, u)| m == "DELETE" && u.contains("/containers/mock-cid-123"));
    assert!(create_idx < kill_idx, "create must happen before kill: {rec:?}");
    assert!(kill_idx < remove_idx, "kill must happen before remove: {rec:?}");

    server.abort();
}
